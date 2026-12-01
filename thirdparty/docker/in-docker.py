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

"""Runs thirdparty/build.py inside a toolchain builder image.

Requires bin/impala-config.sh to be sourced. Everything after IMAGE is passed to
build.py, e.g.:
  thirdparty/docker/in-docker.py impala-toolchain-redhat9 snappy
  thirdparty/docker/in-docker.py impala-toolchain-ubuntu2404 --print-keys

The container runs as the current user and sees:
  /impala          $IMPALA_HOME, read-only
  /toolchain       <work dir>/<image>: IMPALA_TOOLCHAIN inside the container, holding
                   the installed packages, the local binary cache, build scratch
                   directories and logs. A fixed path, so that the absolute paths
                   recorded in built packages are the same on every host.
  /thirdparty-src  the source cache, shared with builds outside containers
  /ccache          the ccache directory

The container gets the package versions and cache settings of the host environment,
but never AWS credentials: nothing is uploaded from inside the container. Upload the
built artifacts from the host with thirdparty/upload-cache.py (see
bin/jenkins/populate-toolchain-cache.sh).
"""

import argparse
import os
import re
import shlex
import subprocess
import sys

CONTAINER_IMPALA_HOME = "/impala"
CONTAINER_TOOLCHAIN = "/toolchain"
CONTAINER_SOURCE_CACHE = "/thirdparty-src"
CONTAINER_CCACHE = "/ccache"

# Host settings forwarded to the container, besides IMPALA_*_VERSION.
FORWARDED_ENV = [
  "IMPALA_TOOLCHAIN_CACHE_URL", "IMPALA_THIRDPARTY_SOURCE_URL", "IMPALA_BUILD_THREADS",
  "IMPALA_THIRDPARTY_VERIFY_SOURCES", "IMPALA_TOOLCHAIN_ALLOW_BUILD",
  "http_proxy", "https_proxy", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
]
VERSION_VAR = re.compile(r"^IMPALA_[A-Z0-9_]+_VERSION$")


def parse_args(argv):
  parser = argparse.ArgumentParser(
      description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
  parser.add_argument("--work-dir",
                      help="Host directory holding one directory per image "
                      "(default: $IMPALA_TOOLCHAIN/thirdparty-docker)")
  parser.add_argument("--docker-args", default="",
                      help="Extra arguments for 'docker run', e.g. "
                      "--docker-args='--memory 64g'")
  parser.add_argument("--dry-run", action="store_true",
                      help="Print the docker command instead of running it")
  parser.add_argument("--print-toolchain-dir", action="store_true",
                      help="Print the host directory mounted at /toolchain for IMAGE "
                      "(its local binary cache is <dir>/thirdparty-cache) and exit")
  parser.add_argument("image", metavar="IMAGE", help="Builder image, e.g. "
                      "impala-toolchain-ubuntu2404 (see build-images.py)")
  parser.add_argument("build_args", nargs=argparse.REMAINDER, metavar="BUILD_ARGS",
                      help="Arguments for thirdparty/build.py")
  return parser.parse_args(argv)


def image_dir_name(image):
  """Directory name for an image, e.g. registry/impala-toolchain-x:tag ->
  registry_impala-toolchain-x_tag."""
  return re.sub(r"[/:@]", "_", image)


def container_env(host_env):
  """The environment of the build inside the container."""
  env = dict((k, v) for k, v in host_env.items()
             if VERSION_VAR.match(k) or k in FORWARDED_ENV)
  env.update({
    "IMPALA_HOME": CONTAINER_IMPALA_HOME,
    "IMPALA_TOOLCHAIN": CONTAINER_TOOLCHAIN,
    "IMPALA_TOOLCHAIN_PACKAGES_HOME": "{0}/toolchain-packages-gcc{1}-inline".format(
        CONTAINER_TOOLCHAIN, host_env["IMPALA_GCC_VERSION"]),
    "IMPALA_TOOLCHAIN_SOURCE": "inline",
    "IMPALA_TOOLCHAIN_CACHE_UPLOAD": "false",
    "IMPALA_THIRDPARTY_SOURCE_CACHE": CONTAINER_SOURCE_CACHE,
    "CCACHE_DIR": CONTAINER_CCACHE,
    "HOME": CONTAINER_TOOLCHAIN + "/home",
    "PYTHONDONTWRITEBYTECODE": "1",
  })
  return env


def host_dirs(host_env, work_dir, image):
  """The host directories mounted into the container."""
  toolchain = host_env.get("IMPALA_TOOLCHAIN") or \
      os.path.join(host_env["IMPALA_HOME"], "toolchain")
  work_dir = work_dir or os.path.join(toolchain, "thirdparty-docker")
  source_cache = host_env.get("IMPALA_THIRDPARTY_SOURCE_CACHE") \
      or os.path.join(toolchain, "thirdparty-src")
  return {
    CONTAINER_IMPALA_HOME: host_env["IMPALA_HOME"],
    CONTAINER_TOOLCHAIN: os.path.join(work_dir, image_dir_name(image)),
    CONTAINER_SOURCE_CACHE: source_cache,
    CONTAINER_CCACHE: host_env.get("CCACHE_DIR") or os.path.join(work_dir, "ccache"),
  }


def docker_command(image, build_args, host_env, dirs, docker_args="",
                   uid=None, gid=None):
  uid = os.getuid() if uid is None else uid
  gid = os.getgid() if gid is None else gid
  cmd = ["docker", "run", "--rm", "-i", "--init",
         "-u", "{0}:{1}".format(uid, gid),
         "-v", "/etc/passwd:/etc/passwd:ro", "-v", "/etc/group:/etc/group:ro",
         "-w", CONTAINER_IMPALA_HOME]
  for target in sorted(dirs):
    mode = ":ro" if target == CONTAINER_IMPALA_HOME else ""
    cmd += ["-v", "{0}:{1}{2}".format(dirs[target], target, mode)]
  for k, v in sorted(container_env(host_env).items()):
    cmd += ["-e", "{0}={1}".format(k, v)]
  cmd += shlex.split(docker_args)
  cmd += [image, "python3", CONTAINER_IMPALA_HOME + "/thirdparty/build.py"]
  cmd += build_args
  return cmd


def main(argv):
  args = parse_args(argv)
  for var in ["IMPALA_HOME", "IMPALA_GCC_VERSION"]:
    if not os.environ.get(var):
      sys.exit("{0} is not set: source bin/impala-config.sh first".format(var))
  dirs = host_dirs(os.environ, args.work_dir, args.image)
  if args.print_toolchain_dir:
    print(dirs[CONTAINER_TOOLCHAIN])
    return 0
  build_args = args.build_args
  if build_args[:1] == ["--"]:
    build_args = build_args[1:]
  cmd = docker_command(args.image, build_args, os.environ, dirs, args.docker_args)
  if args.dry_run:
    print(" ".join(shlex.quote(c) for c in cmd))
    return 0
  # Create the mounted directories as the current user; docker would create missing
  # ones as root.
  for target, path in dirs.items():
    if target != CONTAINER_IMPALA_HOME:
      os.makedirs(path, exist_ok=True)
  os.makedirs(os.path.join(dirs[CONTAINER_TOOLCHAIN], "home"), exist_ok=True)
  return subprocess.call(cmd)


if __name__ == "__main__":
  sys.exit(main(sys.argv[1:]))
