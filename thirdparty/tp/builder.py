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

"""Fetches toolchain packages from the binary caches or builds them from source.

Packages are installed into IMPALA_TOOLCHAIN_PACKAGES_HOME/<name>-<version>, the same
layout as prebuilt packages, with a toolchain_package_version.txt marker containing
'inline-<key>'. Recipes build directly into that directory (BUILD_DIR), because
dependencies are found as $BUILD_DIR/<dep>-<version> and the gcc runtime libraries are
symlinked with relative links into ../../gcc-<version>/lib64.
"""

import fcntl
import json
import logging
import multiprocessing
import multiprocessing.pool
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time

from tp import THIRDPARTY_DIR
from tp import cache
from tp import keys

LOG = logging.getLogger(__name__)

MARKER_FILE = "toolchain_package_version.txt"
PROVENANCE_FILE = "toolchain-build-info.json"
MARKER_PREFIX = "inline-"

# Host environment variables passed through to recipes. Everything else is scrubbed:
# bin/impala-config.sh exports many variables (S3_BUCKET, AWS_*, CLASSPATH, PATH with
# toolchain and cluster binaries) that must not leak into third-party builds.
PASSTHROUGH_ENV = [
  "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "TERM",
  "http_proxy", "https_proxy", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
]
DEFAULT_SYSTEM_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
# Number of cached packages downloaded and installed concurrently.
FETCH_THREADS = 4


class BuildError(Exception):
  pass


class Config(object):
  """Settings of the builder, normally taken from the environment."""

  def __init__(self, packages_home, cache_dir, scratch_dir, source_cache_dir,
               cache_url=None, upload_url=None, upload_profile=None,
               source_url="https://native-toolchain.s3.amazonaws.com/source",
               allow_build=True, use_local_cache=True, use_remote_cache=True,
               force=False, keep_scratch=False, verify_sources=True,
               build_threads=None, debug=False, use_ccache="auto", ccache_dir=None,
               system_path=DEFAULT_SYSTEM_PATH):
    self.packages_home = packages_home
    self.cache_dir = cache_dir
    self.scratch_dir = scratch_dir
    self.source_cache_dir = source_cache_dir
    self.cache_url = cache_url
    self.upload_url = upload_url
    self.upload_profile = upload_profile
    self.source_url = source_url
    self.allow_build = allow_build
    self.use_local_cache = use_local_cache
    self.use_remote_cache = use_remote_cache
    self.force = force
    self.keep_scratch = keep_scratch
    self.verify_sources = verify_sources
    self.build_threads = build_threads or multiprocessing.cpu_count()
    self.debug = debug
    self.use_ccache = use_ccache
    self.ccache_dir = ccache_dir
    self.system_path = system_path

  @staticmethod
  def from_env(env=os.environ, **overrides):
    toolchain = env.get("IMPALA_TOOLCHAIN") or \
        os.path.join(env["IMPALA_HOME"], "toolchain")

    def flag(var, default):
      return env.get(var, default).lower() in ("1", "true", "yes")

    def value(var, default=None):
      return env.get(var) or default

    upload = flag("IMPALA_TOOLCHAIN_CACHE_UPLOAD", "false")
    threads = value("IMPALA_BUILD_THREADS")
    args = dict(
      packages_home=env["IMPALA_TOOLCHAIN_PACKAGES_HOME"],
      cache_dir=value("IMPALA_TOOLCHAIN_LOCAL_CACHE",
                      os.path.join(toolchain, "thirdparty-cache")),
      scratch_dir=value("IMPALA_THIRDPARTY_SCRATCH_DIR",
                        os.path.join(toolchain, "thirdparty-build")),
      source_cache_dir=value("IMPALA_THIRDPARTY_SOURCE_CACHE",
                             os.path.join(toolchain, "thirdparty-src")),
      cache_url=value("IMPALA_TOOLCHAIN_CACHE_URL"),
      upload_url=value("IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL") if upload else None,
      upload_profile=value("IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE"),
      allow_build=flag("IMPALA_TOOLCHAIN_ALLOW_BUILD", "true"),
      verify_sources=flag("IMPALA_THIRDPARTY_VERIFY_SOURCES", "true"),
      build_threads=int(threads) if threads else None,
      ccache_dir=value("CCACHE_DIR"),
      system_path=value("IMPALA_THIRDPARTY_SYSTEM_PATH", DEFAULT_SYSTEM_PATH),
    )
    if env.get("IMPALA_THIRDPARTY_SOURCE_URL"):
      args["source_url"] = env["IMPALA_THIRDPARTY_SOURCE_URL"]
    args.update(overrides)
    return Config(**args)


class Builder(object):
  def __init__(self, config, plat, env=os.environ, root=THIRDPARTY_DIR):
    self.config = config
    self.platform = plat
    self.env = env
    self.root = root
    self.local_cache = cache.LocalCache(config.cache_dir)
    self.remote_cache = cache.RemoteCache(config.cache_url) \
        if config.cache_url and config.use_remote_cache else None
    self.uploader = cache.S3Uploader(config.upload_url, config.upload_profile) \
        if config.upload_url else None
    self.built = []
    self.fetched = []
    self.force_nodes = []
    # Artifacts known to be missing from the remote cache.
    self.remote_misses = set()

  # ---------------------------------------------------------------------------------
  # Installed packages

  def pkg_dir(self, node):
    return os.path.join(self.config.packages_home, node.dirname)

  def marker(self, node):
    return MARKER_PREFIX + node.key

  def is_installed(self, node):
    marker = os.path.join(self.pkg_dir(node), MARKER_FILE)
    if not os.path.isfile(marker):
      return False
    with open(marker) as f:
      return f.read().strip() == self.marker(node)

  # ---------------------------------------------------------------------------------
  # Caches

  def artifact(self, node):
    return cache.artifact_path(node, self.platform)

  def find_cached(self, node):
    """Returns the local path of a cached artifact of 'node', fetching it from the
    remote cache if needed, or None."""
    rel = self.artifact(node)
    if self.config.use_local_cache:
      path = self.local_cache.get(rel)
      if path:
        return path
    if self.remote_cache and rel not in self.remote_misses:
      try:
        path = self.remote_cache.fetch(rel, self.local_cache)
        if not path:
          self.remote_misses.add(rel)
        return path
      except Exception as e:
        raise BuildError("Could not fetch {0} from the binary cache at {1}: {2}. Set "
            "IMPALA_TOOLCHAIN_CACHE_URL to empty to disable the remote cache and build "
            "packages locally.".format(node.dirname, self.config.cache_url, e))
    return None

  def install_archive(self, node, path):
    LOG.info("Installing %s from %s", node.dirname, path)
    cache.validate_archive(path, node.dirname)
    tmp = tempfile.mkdtemp(prefix=".install-" + node.dirname + "-",
                           dir=self.config.packages_home)
    try:
      cache.extract_archive(path, tmp)
      with open(os.path.join(tmp, node.dirname, MARKER_FILE)) as f:
        if f.read().strip() != self.marker(node):
          raise BuildError("Archive {0} has an unexpected marker".format(path))
      dest = self.pkg_dir(node)
      if os.path.lexists(dest):
        shutil.rmtree(dest)
      os.rename(os.path.join(tmp, node.dirname), dest)
    finally:
      shutil.rmtree(tmp, ignore_errors=True)

  # ---------------------------------------------------------------------------------
  # Building

  def recipe_env(self, node, scratch):
    c = self.config
    env = dict((k, self.env[k]) for k in PASSTHROUGH_ENV if k in self.env)
    path = c.system_path
    for var in node.recipe.host_env:
      if self.env.get(var):
        env[var] = self.env[var]
        if var == "JAVA_HOME":
          path = os.path.join(self.env[var], "bin") + ":" + path
    env.update(keys.invocation(node)["env"])
    env.update({
      "PATH": path,
      "SOURCE_DIR": scratch,
      "BUILD_DIR": c.packages_home,
      "BUILD_THREADS": str(c.build_threads),
      "DEBUG": "1" if c.debug else "0",
      "USE_CCACHE": str(c.use_ccache),
      "THIRDPARTY_SOURCE_URL": c.source_url,
      "THIRDPARTY_SOURCE_CACHE": c.source_cache_dir,
      "THIRDPARTY_SOURCES_SHA256": os.path.join(self.root, keys.SOURCES_SHA256),
      "THIRDPARTY_SOURCES_GIT": os.path.join(self.root, keys.SOURCES_GIT),
      "THIRDPARTY_VERIFY_SOURCES": "1" if c.verify_sources else "0",
    })
    if c.ccache_dir:
      env["CCACHE_DIR"] = c.ccache_dir
    return env

  def prepare_scratch(self, node):
    scratch = os.path.join(self.config.scratch_dir, node.dirname)
    if os.path.lexists(scratch):
      shutil.rmtree(scratch)
    for rel in keys.recipe_files(node.name, node.version, self.root):
      dest = os.path.join(scratch, rel)
      os.makedirs(os.path.dirname(dest), exist_ok=True)
      shutil.copy2(os.path.join(self.root, rel), dest)
    os.makedirs(os.path.join(scratch, "check"))
    return scratch

  def build(self, node):
    if not self.config.allow_build:
      raise BuildError(
          "{0} is not available in the binary cache for {1}/{2} and building is "
          "disabled (IMPALA_TOOLCHAIN_ALLOW_BUILD=false)".format(
              node.dirname, self.platform.arch, self.platform.os_label))
    LOG.info("Building %s from source (key %s)", node.dirname, node.key[:12])
    start = time.time()
    dest = self.pkg_dir(node)
    if os.path.lexists(dest):
      shutil.rmtree(dest)
    scratch = self.prepare_scratch(node)
    log_dir = os.path.join(self.config.scratch_dir, "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, node.dirname + ".log")
    script = os.path.join(scratch, "source", node.name, node.recipe.script(node.version))
    cmd = ["bash", "-c", 'source "$SOURCE_DIR/env.sh" && exec bash "$0" "$@"', script] \
        + node.recipe.args
    with open(log_path, "w") as log:
      rc = subprocess.call(cmd, env=self.recipe_env(node, scratch), cwd=scratch,
                           stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    recipe_logs = [os.path.join(scratch, "check", f)
                   for f in sorted(os.listdir(os.path.join(scratch, "check")))
                   if f.endswith(".log")]
    for f in recipe_logs:
      shutil.copy(f, os.path.join(log_dir, node.dirname + ".recipe.log"))
    if rc != 0 or not os.path.isdir(dest):
      self._report_failure(node, rc, log_path, recipe_logs)
      if os.path.lexists(dest):
        shutil.rmtree(dest)
      raise BuildError("Failed to build {0}; see {1}".format(node.dirname, log_dir))
    self.write_metadata(node, time.time() - start)
    if not self.config.keep_scratch:
      shutil.rmtree(scratch, ignore_errors=True)
    LOG.info("Built %s in %d s", node.dirname, time.time() - start)
    self.built.append(node)

  def _report_failure(self, node, rc, log_path, recipe_logs):
    LOG.error("Build of %s failed (exit code %s). Last lines of the logs:",
              node.dirname, rc)
    for f in [log_path] + recipe_logs:
      with open(f, errors="replace") as fh:
        lines = fh.readlines()[-40:]
      sys.stderr.write("==> {0} <==\n{1}\n".format(f, "".join(lines)))

  def write_metadata(self, node, duration):
    dest = self.pkg_dir(node)
    with open(os.path.join(dest, MARKER_FILE), "w") as f:
      f.write(self.marker(node) + "\n")
    info = {
      "name": node.name,
      "version": node.version,
      "key": node.key,
      "deps": dict((d.dirname, d.key) for d in node.deps),
      "platform": self.platform.to_json(),
      "host": {
        "os_release": self.platform.os_release,
        "system_gcc": _command_output(["gcc", "-dumpfullversion"]),
        "java": _command_output(["java", "-version"]) if node.recipe.host_env else None,
        "impala_commit": _command_output(
            ["git", "-C", self.root, "rev-parse", "HEAD"]),
        "kernel": platform.release(),
      },
      "build_seconds": int(duration),
      "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with open(os.path.join(dest, PROVENANCE_FILE), "w") as f:
      json.dump(info, f, indent=2, sort_keys=True)
      f.write("\n")

  def store(self, node):
    """Archives an installed package into the local cache (and uploads it)."""
    rel = self.artifact(node)
    path = self.local_cache.path(rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), suffix=".tmp")
    os.close(fd)
    try:
      cache.create_archive(self.config.packages_home, node.dirname, tmp)
      path = self.local_cache.put_file(rel, tmp, cache.sha256_file(tmp))
    finally:
      if os.path.exists(tmp):
        os.unlink(tmp)
    self.upload(node, path)

  def upload(self, node, path):
    if self.uploader:
      self.uploader.upload(self.artifact(node), path)

  # ---------------------------------------------------------------------------------
  # Top level

  def ensure(self, node):
    """Makes sure 'node' is installed, fetching or building it as needed."""
    if self._is_forced(node):
      self._build_with_deps(node)
      return
    if self.is_installed(node):
      return
    path = self.find_cached(node)
    if path:
      self.install_archive(node, path)
      self.fetched.append(node)
      if self.uploader:
        self.upload(node, path)
    else:
      self._build_with_deps(node)
    for d in node.runtime_deps:
      self.ensure(d)

  def _build_with_deps(self, node):
    for d in node.deps:
      self.ensure(d)
    self.build(node)
    self.store(node)

  def _is_forced(self, node):
    return self.config.force and node in self.force_nodes and node not in self.built

  def _fetch_and_install(self, node):
    """Installs 'node' from the local or remote cache. Returns whether it was cached."""
    path = self.find_cached(node)
    if not path:
      return False
    self.install_archive(node, path)
    if self.uploader:
      self.upload(node, path)
    return True

  def install_cached(self, nodes):
    """Downloads and installs the cached artifacts of not yet installed nodes in
    parallel. A node missing from the caches will be built, so its dependencies are
    installed next, and so on, until only the packages that must be built are left
    to ensure()."""
    seen = set()
    todo = list(nodes)
    pool = multiprocessing.pool.ThreadPool(FETCH_THREADS)
    try:
      while todo:
        to_build = []
        fetch = []
        for n in todo:
          if n.ident in seen:
            continue
          seen.add(n.ident)
          if self._is_forced(n):
            to_build.append(n)
          elif not self.is_installed(n):
            fetch.append(n)
        found = pool.map(self._fetch_and_install, fetch, 1)
        fetched = [n for n, ok in zip(fetch, found) if ok]
        self.fetched.extend(fetched)
        # Forced and missing nodes are built, which needs their dependencies. Like
        # ensure(), fetched nodes only need their runtime dependencies.
        to_build += [n for n, ok in zip(fetch, found) if not ok]
        todo = [d for n in to_build for d in n.deps + n.runtime_deps] + \
            [d for n in fetched for d in n.runtime_deps]
    finally:
      # map() waits for all installs, even if one fails. Also wait for the worker
      # threads to exit before the packages directory is unlocked.
      pool.close()
      pool.join()

  def ensure_all(self, nodes):
    """Installs 'nodes' (and the runtime dependencies they need)."""
    self.force_nodes = list(nodes) if self.config.force else []
    os.makedirs(self.config.packages_home, exist_ok=True)
    lock_path = os.path.join(self.config.packages_home, ".thirdparty.lock")
    with open(lock_path, "w") as lock:
      fcntl.flock(lock, fcntl.LOCK_EX)
      runtime = [d for n in nodes for d in n.runtime_deps]
      self.install_cached(list(nodes) + [d for d in runtime if d not in nodes])
      for n in nodes:
        self.ensure(n)
    return self.built, self.fetched


def _command_output(cmd):
  try:
    out = subprocess.check_output(cmd, stderr=subprocess.STDOUT)
    return out.decode("utf-8", "replace").strip()
  except (OSError, subprocess.CalledProcessError):
    return None


def ensure_packages(names, env=os.environ, **overrides):
  """Installs every configured version of the toolchain packages 'names' into
  IMPALA_TOOLCHAIN_PACKAGES_HOME, fetching them from the binary caches or building
  them. 'overrides' override Config settings taken from the environment."""
  from tp import graph
  plat = graph.detect_platform()
  g = graph.Graph(env, plat)
  nodes = g.requested(names)
  keys.compute_keys(list(g.nodes.values()), plat)
  b = Builder(Config.from_env(env, **overrides), plat, env=env)
  built, fetched = b.ensure_all(nodes)
  LOG.info("Toolchain: %d package(s) built, %d fetched from the binary cache",
           len(built), len(fetched))
  return built, fetched
