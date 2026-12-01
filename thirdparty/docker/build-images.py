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

"""Builds the toolchain builder images, tagged impala-toolchain-<distro>.

Builds every <distro>.df in this directory in parallel, or a single one with
--docker_file. Prints the tags of the images that were built successfully, and writes a
log per image to <tag>.log in the current directory.
"""

import argparse
import glob
import logging
import os
import subprocess
import sys

LOG = logging.getLogger("build-images.py")

DOCKER_DIR = os.path.dirname(os.path.abspath(__file__))
TAG_PREFIX = "impala-toolchain-"

# Distros built for both amd64 and arm64 with --multi. Multi-platform builds require
# QEMU and a docker-container builder, see README.md.
ARM_PLATFORMS = [
  "redhat8", "redhat9", "redhat10", "ubuntu2004", "ubuntu2204", "ubuntu2404",
]


def parse_args():
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--docker_file", help="A single docker file to build")
  parser.add_argument("--registry", help="Push the images to this registry")
  parser.add_argument("--builder", help="The docker buildx builder to use")
  parser.add_argument("--multi", action="store_true",
                      help="Build multi-platform images. They are not loaded into the "
                      "local docker images, so this needs --registry.")
  return parser.parse_args()


def build_command(docker_file, args):
  distro = os.path.basename(docker_file)[:-len(".df")]
  tag = TAG_PREFIX + distro
  if args.registry:
    tag = "{0}/{1}".format(args.registry.rstrip("/"), tag)
  cmd = ["docker", "buildx", "build", "-f", docker_file, "-t", tag]
  if args.builder:
    cmd += ["--builder", args.builder]
  if args.registry:
    cmd.append("--push")
  elif not args.multi:
    cmd.append("--load")
  if args.multi and distro in ARM_PLATFORMS:
    cmd.append("--platform=linux/amd64,linux/arm64")
  cmd.append(DOCKER_DIR)
  return tag, cmd


def main():
  logging.basicConfig(level=logging.INFO)
  args = parse_args()
  if args.multi and not args.registry:
    sys.exit("--multi requires --registry")
  if args.docker_file:
    docker_file = args.docker_file
    if not os.path.exists(docker_file):
      docker_file = os.path.join(DOCKER_DIR, args.docker_file)
    if not os.path.exists(docker_file):
      sys.exit("Docker file {0} does not exist".format(args.docker_file))
    docker_files = [os.path.abspath(docker_file)]
  else:
    docker_files = sorted(glob.glob(os.path.join(DOCKER_DIR, "*.df")))

  procs = []
  for docker_file in docker_files:
    tag, cmd = build_command(docker_file, args)
    log_file = os.path.basename(tag) + ".log"
    LOG.info("Running: %s Log: %s", " ".join(cmd), log_file)
    with open(log_file, "w") as log:
      procs.append((subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT),
                    tag, log_file))

  rc = 0
  for proc, tag, log_file in procs:
    if proc.wait() != 0:
      rc = 1
      LOG.error("Error building %s. Refer to logs at %s", tag, log_file)
    else:
      print(tag)
  return rc


if __name__ == "__main__":
  sys.exit(main())
