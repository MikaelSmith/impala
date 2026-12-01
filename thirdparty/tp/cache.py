# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Local and remote binary caches of built packages.

Artifacts are stored at '<base>/<artifact_path(node)>', i.e.
  v1/<arch>/<os label>/<name>/<name>-<version>-<key prefix>.tar.gz
next to a '.sha256' sidecar holding the sha256 of the archive. An artifact without a
sidecar is treated as missing: the sidecar is written (uploaded) last.

The remote cache is read with plain HTTP(S) GETs (file:// URLs also work, e.g. for a
shared filesystem). Uploads go to S3 with the aws CLI and never overwrite an existing
object, so that the first artifact published for a key is the one everyone uses. This
is enforced by S3 itself with conditional writes (PutObject with If-None-Match: *), so
it does not depend on the uploader's permissions to read the bucket.
"""

import hashlib
import logging
import os
import posixpath
import shutil
import subprocess
import tarfile
import tempfile
import time

from urllib.error import HTTPError, URLError
from urllib.request import urlopen

LOG = logging.getLogger(__name__)

LAYOUT_VERSION = "v1"
KEY_PREFIX_LEN = 20
# Mode of cached files. Archives are created with tempfile.mkstemp() (mode 0600), so the
# mode is set explicitly to keep caches readable by other users, e.g. when shared on a
# filesystem and used through a file:// URL.
FILE_MODE = 0o644


def artifact_path(node, plat):
  name = "{0}-{1}-{2}.tar.gz".format(node.name, node.version, node.key[:KEY_PREFIX_LEN])
  return posixpath.join(LAYOUT_VERSION, plat.arch, plat.os_label, node.name, name)


def sha256_file(path):
  h = hashlib.sha256()
  with open(path, "rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
      h.update(chunk)
  return h.hexdigest()


class LocalCache(object):
  def __init__(self, root):
    self.root = root

  def path(self, rel):
    return os.path.join(self.root, *rel.split("/"))

  def get(self, rel):
    """Returns the path of a verified local artifact, or None."""
    path = self.path(rel)
    sidecar = path + ".sha256"
    if not (os.path.isfile(path) and os.path.isfile(sidecar)):
      return None
    with open(sidecar) as f:
      expected = f.read().split()[0]
    if sha256_file(path) != expected:
      LOG.warning("Removing corrupt cached artifact %s", path)
      os.unlink(sidecar)
      os.unlink(path)
      return None
    return path

  def put_file(self, rel, src, digest):
    """Moves 'src' into the cache as 'rel', and writes its sidecar."""
    path = self.path(rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    os.chmod(src, FILE_MODE)
    os.rename(src, path)
    tmp = path + ".sha256.tmp"
    with open(tmp, "w") as f:
      f.write("{0}  {1}\n".format(digest, os.path.basename(path)))
    os.chmod(tmp, FILE_MODE)
    os.rename(tmp, path + ".sha256")
    return path


def _fetch_url(url, dest):
  """Downloads 'url' to 'dest'. Returns False if it does not exist."""
  for attempt in range(1, 4):
    try:
      resp = urlopen(url, timeout=60)
      try:
        with open(dest, "wb") as f:
          shutil.copyfileobj(resp, f, 1 << 20)
      finally:
        resp.close()
      return True
    except HTTPError as e:
      # S3 returns 403 for missing objects when listing is not allowed.
      if e.code in (403, 404):
        return False
      err = e
    except URLError as e:
      if isinstance(e.reason, (FileNotFoundError, IsADirectoryError)):
        return False
      err = e
    except (IOError, OSError) as e:
      err = e
    LOG.warning("Download of %s failed (attempt %d): %s", url, attempt, err)
    time.sleep(2 * attempt)
  raise Exception("Failed to download {0}: {1}".format(url, err))


class RemoteCache(object):
  def __init__(self, url):
    self.url = url.rstrip("/")

  def fetch(self, rel, local_cache):
    """Downloads artifact 'rel' into the local cache. Returns its local path, or None
    if the remote cache does not have it."""
    url = self.url + "/" + rel
    dest = local_cache.path(rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    fd, tmp_sidecar = tempfile.mkstemp(dir=os.path.dirname(dest), suffix=".tmp")
    os.close(fd)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(dest), suffix=".tmp")
    os.close(fd)
    try:
      if not _fetch_url(url + ".sha256", tmp_sidecar):
        return None
      with open(tmp_sidecar) as f:
        expected = f.read().split()[0]
      LOG.info("Downloading %s", url)
      if not _fetch_url(url, tmp):
        return None
      actual = sha256_file(tmp)
      if actual != expected:
        raise Exception("Checksum mismatch for {0}: expected {1}, got {2}".format(
            url, expected, actual))
      return local_cache.put_file(rel, tmp, actual)
    finally:
      for f in (tmp, tmp_sidecar):
        if os.path.exists(f):
          os.unlink(f)


# The maximum size of a single PutObject. Conditional writes need a single PUT, i.e.
# they can't use 'aws s3 cp', which switches to multipart uploads for large files.
MAX_PUT_SIZE = 5 * 1024 ** 3

# Errors of a conditional write when the object exists, or is being written
# concurrently by another conditional write.
OBJECT_EXISTS_ERRORS = ["PreconditionFailed", "ConditionalRequestConflict"]


class S3Uploader(object):
  """Uploads artifacts to 's3://bucket/prefix' with the aws CLI, without ever
  overwriting existing objects."""

  def __init__(self, url, profile=None):
    if not url.startswith("s3://"):
      raise Exception("Upload URL must be an s3:// URL: {0}".format(url))
    self.bucket, _, self.prefix = url[len("s3://"):].partition("/")
    self.prefix = self.prefix.strip("/")
    self.profile = profile

  def _aws(self, args):
    """Runs an aws CLI command. Returns its exit code and stderr."""
    cmd = ["aws"]
    env = dict(os.environ)
    if self.profile:
      cmd += ["--profile", self.profile]
      # impala-config.sh exports (possibly dummy) AWS credentials for tests, which
      # would take precedence over the profile.
      for var in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]:
        env.pop(var, None)
    proc = subprocess.Popen(cmd + args, env=env, stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE)
    _, err = proc.communicate()
    return proc.returncode, err.decode("utf-8", "replace")

  def _key(self, rel):
    return posixpath.join(self.prefix, rel) if self.prefix else rel

  def _url(self, rel):
    return "s3://{0}/{1}".format(self.bucket, self._key(rel))

  def exists(self, rel):
    """Whether the object exists. Only an optimization to avoid uploading large
    archives again: it needs read access (s3:GetObject), and any error (e.g. access
    denied) is treated as 'does not exist'."""
    rc, _ = self._aws(["s3api", "head-object", "--bucket", self.bucket,
                       "--key", self._key(rel)])
    return rc == 0

  def put_if_absent(self, rel, path):
    """Uploads 'path' as 'rel' unless the object exists. Returns whether it was
    written."""
    if os.path.getsize(path) > MAX_PUT_SIZE:
      raise Exception("{0} is larger than the maximum size of a single upload "
          "({1} bytes)".format(path, MAX_PUT_SIZE))
    LOG.info("Uploading %s", self._url(rel))
    rc, err = self._aws(["s3api", "put-object", "--bucket", self.bucket,
                         "--key", self._key(rel), "--body", path,
                         "--if-none-match", "*"])
    if rc == 0:
      return True
    if any(e in err for e in OBJECT_EXISTS_ERRORS):
      return False
    raise Exception("Failed to upload {0}: {1}".format(self._url(rel), err.strip()))

  def upload(self, rel, path):
    """Uploads an artifact and then its sidecar. Returns whether the artifact was
    uploaded; existing objects are never overwritten."""
    if self.exists(rel + ".sha256"):
      LOG.info("%s already exists, not uploading", self._url(rel))
      return False
    if not self.put_if_absent(rel, path):
      LOG.warning("%s already exists and was not overwritten, so its sidecar is not "
                  "uploaded either. If %s.sha256 does not exist, an earlier upload was "
                  "interrupted: delete the archive and upload again.", self._url(rel),
                  self._url(rel))
      return False
    if not self.put_if_absent(rel + ".sha256", path + ".sha256"):
      LOG.warning("%s.sha256 already exists and was not overwritten", self._url(rel))
      return False
    return True


def validate_archive(path, top_dir):
  """Checks that every member of the archive is inside 'top_dir', and that symlinks
  only point inside the directory the archive is extracted into (e.g. to the gcc
  runtime libraries in a sibling package directory)."""
  with tarfile.open(path, "r|gz") as tar:
    for m in tar:
      name = m.name.rstrip("/")
      parts = name.split("/")
      if name.startswith("/") or ".." in parts or parts[0] != top_dir:
        raise Exception("Unexpected member {0} in {1}".format(m.name, path))
      if not (m.isfile() or m.isdir() or m.issym() or m.islnk()):
        raise Exception("Unexpected member type of {0} in {1}".format(m.name, path))
      if m.islnk() and m.linkname.split("/")[0] != top_dir:
        raise Exception("Hard link {0} -> {1} points outside of {2} in {3}".format(
            m.name, m.linkname, top_dir, path))
      if m.issym():
        target = posixpath.normpath(posixpath.join(posixpath.dirname(name), m.linkname))
        if m.linkname.startswith("/") or target == ".." or target.startswith("../"):
          raise Exception("Symlink {0} -> {1} points outside of the packages directory "
              "in {2}".format(m.name, m.linkname, path))


def create_archive(packages_home, dirname, dest):
  """Creates a reproducible gzipped tarball of packages_home/dirname at 'dest'."""
  compress = "pigz" if shutil.which("pigz") else "gzip"
  tar_cmd = ["tar", "--sort=name", "--owner=0", "--group=0", "--numeric-owner",
             "--mtime=@0", "-C", packages_home, "-cf", "-", dirname]
  with open(dest, "wb") as out:
    tar = subprocess.Popen(tar_cmd, stdout=subprocess.PIPE)
    gz = subprocess.Popen([compress, "-n", "-c"], stdin=tar.stdout, stdout=out)
    tar.stdout.close()
    gz_rc = gz.wait()
    tar_rc = tar.wait()
  if tar_rc != 0 or gz_rc != 0:
    raise Exception("Failed to create archive {0}".format(dest))


def extract_archive(path, dest_dir):
  compress = "pigz" if shutil.which("pigz") else "gzip"
  subprocess.check_call(["tar", "--use-compress-program=" + compress, "-xf", path,
                         "-C", dest_dir, "--no-same-owner"])
