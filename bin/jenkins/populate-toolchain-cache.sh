#!/bin/bash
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

# Builds every native toolchain package that is missing from the binary cache for a
# platform (OS label and architecture), and uploads it. Run it for each supported
# platform, either
#  - in a toolchain builder image (TOOLCHAIN_DOCKER_IMAGE, see thirdparty/docker/), which
#    is preferred because the result doesn't depend on what is installed on the host, or
#  - directly on hosts set up with INSTALL_TOOLCHAIN_BUILD_DEPS=true
#    bin/bootstrap_system.sh, at a fixed IMPALA_TOOLCHAIN path.
# The packages are built without access to the upload credentials. Afterwards, exactly
# the artifacts of this build are uploaded from the host with thirdparty/upload-cache.py.
# See thirdparty/README.md.
#
# SECURITY: only run this from trusted jobs on committed code. Never run it, or expose
# the upload credentials, in jobs that test changes under review: such a change controls
# the build driver and could publish a tampered artifact under the key of an unmodified
# package.
#
# Required environment:
#   IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL: space-separated s3://bucket/prefix URLs the cache
#     is uploaded to, e.g. s3://native-toolchain/thirdparty-cache, optionally followed by
#     mirrors such as s3://native-toolchain-us-west-2/thirdparty-cache
# Optional:
#   IMPALA_TOOLCHAIN_CACHE_URL: URL the cache is read from, to skip existing artifacts.
#     Must be the same location as the first upload URL. Defaults to the HTTPS URL of
#     s3://native-toolchain/thirdparty-cache (see bin/impala-config.sh).
#   IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE: AWS CLI profile with upload credentials
#   TOOLCHAIN_CACHE_BRANCH: the commit must be on this remote branch (origin/master)
#   TOOLCHAIN_DOCKER_IMAGE: build in this builder image, e.g. impala-toolchain-redhat9
#   TOOLCHAIN_DOCKER_WORK_DIR: host directory for the builds in images (default:
#     $IMPALA_TOOLCHAIN/thirdparty-docker)

set -euo pipefail

export IMPALA_HOME=$(cd "$(dirname "$0")/../.."; pwd)
cd "$IMPALA_HOME"

read -r -a UPLOAD_URLS <<< "${IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL:-}"
if [[ ${#UPLOAD_URLS[@]} -eq 0 ]]; then
  echo "ERROR: IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL must be set" >&2
  exit 1
fi
TOOLCHAIN_CACHE_BRANCH=${TOOLCHAIN_CACHE_BRANCH:-origin/master}

# Refuse to publish artifacts built from code that is not on the official branch.
if ! git merge-base --is-ancestor HEAD "$TOOLCHAIN_CACHE_BRANCH"; then
  echo "ERROR: HEAD is not on $TOOLCHAIN_CACHE_BRANCH, refusing to upload" >&2
  exit 1
fi
if [[ -n "$(git status --porcelain -- thirdparty bin/impala-config.sh)" ]]; then
  echo "ERROR: thirdparty/ or bin/impala-config.sh have local changes" >&2
  exit 1
fi

export IMPALA_TOOLCHAIN_SOURCE=inline
. bin/impala-config.sh
: ${IMPALA_TOOLCHAIN_CACHE_URL:?IMPALA_TOOLCHAIN_CACHE_URL must not be empty}
# Builds never upload; see the upload below.
export IMPALA_TOOLCHAIN_CACHE_UPLOAD=false

if [[ -n "${TOOLCHAIN_DOCKER_IMAGE:-}" ]]; then
  : ${TOOLCHAIN_DOCKER_WORK_DIR:=$IMPALA_TOOLCHAIN/thirdparty-docker}
  DOCKER_ARGS=(--work-dir "$TOOLCHAIN_DOCKER_WORK_DIR")
  function build() {
    thirdparty/docker/in-docker.py "${DOCKER_ARGS[@]}" "$TOOLCHAIN_DOCKER_IMAGE" "$@"
  }
  LOCAL_CACHE="$(thirdparty/docker/in-docker.py "${DOCKER_ARGS[@]}" \
      --print-toolchain-dir "$TOOLCHAIN_DOCKER_IMAGE")/thirdparty-cache"
else
  function build() {
    thirdparty/build.py "$@"
  }
  LOCAL_CACHE="${IMPALA_TOOLCHAIN_LOCAL_CACHE:-$IMPALA_TOOLCHAIN/thirdparty-cache}"
fi

ARTIFACTS=$(mktemp)
trap 'rm -f "$ARTIFACTS"' EXIT

# Builds the given packages and records their artifacts for upload.
function build_and_record() {
  build "$@"
  build --print-artifacts "$@" >> "$ARTIFACTS"
}

build_and_record
# Kudu is only needed with the minicluster, so build.py skips it by default.
build_and_record kudu
# The packages that are only needed in other configurations.
IMPALA_THRIFT_JAVA_VERSION=0.11.0-p5 build_and_record thrift
IMPALA_AVRO_VERSION=1.12.2-p1 build_and_record avro

thirdparty/upload-cache.py --cache-dir "$LOCAL_CACHE" --list "$ARTIFACTS" \
    "${UPLOAD_URLS[@]}"
