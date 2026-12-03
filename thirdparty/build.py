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

"""Fetches toolchain packages from the binary cache, or builds them from source.

Requires bin/impala-config.sh to be sourced. Examples:
  thirdparty/build.py                 # all packages bootstrap_toolchain.py would install
  thirdparty/build.py snappy thrift   # specific packages (and what they need)
  thirdparty/build.py --print-keys    # cache keys and status, without building
  thirdparty/build.py --explain orc   # the inputs of a package's cache key
  thirdparty/build.py --print-artifacts  # binary cache paths, e.g. for upload-cache.py
  thirdparty/build.py --force glog    # rebuild glog even if installed or cached
See thirdparty/README.md for details.
"""

import argparse
import json
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tp import builder, graph, keys, manifest  # noqa: E402


def parse_args(argv):
  p = argparse.ArgumentParser(description=__doc__,
                              formatter_class=argparse.RawDescriptionHelpFormatter)
  p.add_argument("packages", nargs="*", metavar="PACKAGE[=VERSION]",
                 help="Packages to install. Defaults to the full toolchain.")
  p.add_argument("--print-keys", action="store_true",
                 help="Print the cache key and status of each package and exit.")
  p.add_argument("--explain", action="store_true",
                 help="Print the documents hashed into the cache keys and exit.")
  p.add_argument("--graph", action="store_true",
                 help="Print the dependency graph (dependencies first) and exit.")
  p.add_argument("--print-artifacts", action="store_true",
                 help="Print the binary cache path of each package (relative to the "
                 "cache root, dependencies first) and exit.")
  p.add_argument("--force", action="store_true",
                 help="Rebuild the requested packages even if installed or cached.")
  p.add_argument("--no-cache", action="store_true",
                 help="Ignore the local and remote binary caches.")
  p.add_argument("--no-remote-cache", action="store_true",
                 help="Ignore the remote binary cache.")
  p.add_argument("--no-build", action="store_true",
                 help="Fail instead of building packages missing from the caches.")
  p.add_argument("--upload", metavar="S3_URL",
                 help="Upload built or fetched artifacts to this s3:// URL.")
  p.add_argument("--keep-scratch", action="store_true",
                 help="Keep the scratch build directories of successful builds.")
  p.add_argument("--allow-unpinned-sources", action="store_true",
                 help="Only warn about sources missing from sources.sha256/.git.")
  p.add_argument("--debug", action="store_true",
                 help="Run recipes with DEBUG=1 (set -x, traced in the build log).")
  return p.parse_args(argv)


def resolve(g, specs):
  if not specs:
    return g.requested(manifest.DEFAULT_PACKAGES)
  nodes = []
  for spec in specs:
    name, _, version = spec.partition("=")
    if version:
      nodes.append(g.node(name, version))
    else:
      nodes.extend(g.requested([name]))
  return nodes


def main(argv):
  logging.basicConfig(level=logging.INFO,
      format="%(asctime)s %(threadName)s %(levelname)s: %(message)s")
  args = parse_args(argv)
  for var in ["IMPALA_HOME", "IMPALA_TOOLCHAIN_PACKAGES_HOME"]:
    if not os.environ.get(var):
      sys.exit("{0} is not set: source bin/impala-config.sh first".format(var))

  plat = graph.detect_platform()
  g = graph.Graph(os.environ, plat)
  nodes = resolve(g, args.packages)
  keys.compute_keys(list(g.nodes.values()), plat)

  overrides = {
    "force": args.force,
    "keep_scratch": args.keep_scratch,
    "debug": args.debug,
  }
  if args.no_cache:
    overrides.update(use_local_cache=False, use_remote_cache=False)
  if args.no_remote_cache:
    overrides["use_remote_cache"] = False
  if args.no_build:
    overrides["allow_build"] = False
  if args.upload:
    overrides["upload_url"] = args.upload
  if args.allow_unpinned_sources:
    overrides["verify_sources"] = False
  config = builder.Config.from_env(**overrides)
  b = builder.Builder(config, plat)

  if args.graph:
    for n in graph.topological_order(nodes):
      print("{0}: {1}".format(n.dirname, " ".join(d.dirname for d in n.deps)))
    return 0
  if args.explain:
    for n in nodes:
      print(json.dumps({n.dirname: keys.key_document(n, plat)}, indent=2,
                       sort_keys=True))
    return 0
  if args.print_artifacts:
    for n in graph.topological_order(nodes):
      print(b.artifact(n))
    return 0
  if args.print_keys:
    for n in graph.topological_order(nodes):
      if b.is_installed(n):
        status = "installed"
      elif config.use_local_cache and b.local_cache.get(b.artifact(n)):
        status = "local-cache"
      else:
        status = "-"
      print("{0:40} {1} {2}".format(n.dirname, n.key, status))
    return 0

  try:
    built, fetched = b.ensure_all(nodes)
  except builder.BuildError as e:
    logging.error("%s", e)
    return 1
  logging.info("Done: %d package(s) built, %d fetched from cache; packages are in %s",
               len(built), len(fetched), config.packages_home)
  return 0


if __name__ == "__main__":
  sys.exit(main(sys.argv[1:]))
