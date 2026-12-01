#!/usr/bin/env python3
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

"""Uploads artifacts from a local binary cache to one or more S3 binary caches.

Uploads the artifacts listed in --list (cache-relative paths, as printed by
'thirdparty/build.py --print-artifacts') that are present in --cache-dir. Artifacts
that are not present locally are skipped: for example, the dependencies of a package
fetched from the remote cache are never downloaded. Artifacts that already exist in S3
are never overwritten.

The AWS CLI profile is taken from IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE, if set.

SECURITY: only upload artifacts built from committed code by trusted jobs, see
bin/jenkins/populate-toolchain-cache.sh.
"""

import argparse
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tp import cache  # noqa: E402

LOG = logging.getLogger("upload-cache.py")


def read_list(path):
  """Reads the artifact list, ignoring blank lines and duplicates."""
  result = []
  with open(path) as f:
    for line in f:
      rel = line.strip()
      if rel and rel not in result:
        if rel.startswith("/") or ".." in rel.split("/"):
          raise Exception("Invalid artifact path: {0}".format(rel))
        result.append(rel)
  return result


def upload_listed(local_cache, uploader, artifacts):
  """Uploads the listed artifacts present in 'local_cache'. Returns the uploaded and the
  skipped (not present locally) artifacts."""
  uploaded = []
  skipped = []
  for rel in artifacts:
    path = local_cache.get(rel)
    if not path:
      skipped.append(rel)
      continue
    if uploader.upload(rel, path):
      uploaded.append(rel)
  return uploaded, skipped


def main(argv):
  logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
  parser = argparse.ArgumentParser(
      description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
  parser.add_argument("--cache-dir", required=True, help="Local binary cache root")
  parser.add_argument("--list", required=True,
                      help="File listing the cache-relative artifact paths to upload")
  parser.add_argument("urls", metavar="S3_URL", nargs="+",
                      help="s3://bucket/prefix to upload to, e.g. a cache and its "
                      "mirrors in other regions")
  args = parser.parse_args(argv)

  profile = os.environ.get("IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE") or None
  artifacts = read_list(args.list)
  local_cache = cache.LocalCache(args.cache_dir)
  for url in args.urls:
    uploaded, skipped = upload_listed(local_cache, cache.S3Uploader(url, profile),
                                      artifacts)
    for rel in skipped:
      LOG.info("Not in the local cache, skipped: %s", rel)
    LOG.info("%s: %d artifact(s) listed, %d uploaded, %d already present in S3, %d not "
             "built locally", url, len(artifacts), len(uploaded),
             len(artifacts) - len(uploaded) - len(skipped), len(skipped))
  return 0


if __name__ == "__main__":
  sys.exit(main(sys.argv[1:]))
