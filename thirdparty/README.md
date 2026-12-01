# Inline toolchain builds

This directory holds the recipes for Impala's native toolchain packages (gcc, binutils,
llvm, boost, thrift, protobuf, kudu, ...), and a driver that either fetches each package
from a binary cache or builds it from source.

It replaces the separate [native-toolchain](https://github.com/cloudera/native-toolchain)
project. The recipes under `source/` were imported from native-toolchain commit
`fee1c934df2782f68594a9d2e2c86ebe26a654a7` (the commit `IMPALA_TOOLCHAIN_COMMIT_HASH`
pointed to at the time), pruned to the versions Impala uses.

## Modes

`IMPALA_TOOLCHAIN_SOURCE` in `bin/impala-config.sh` selects how
`bin/bootstrap_toolchain.py` (run by `buildall.sh`) obtains native toolchain packages:

* `prebuilt` (default): download packages prebuilt by native-toolchain, identified by
  `IMPALA_TOOLCHAIN_BUILD_ID_*`.
* `inline`: install each package from the binary cache, or build it from these recipes.
  Packages go to `$IMPALA_TOOLCHAIN/toolchain-packages-gcc<version>-inline`, so they don't
  clash with prebuilt ones. The layout is otherwise identical, so CMake and the rest of
  the build work unchanged.

To try inline mode, add this to `bin/impala-config-local.sh`:

    export IMPALA_TOOLCHAIN_SOURCE=inline

Packages are then fetched from the binary cache at `IMPALA_TOOLCHAIN_CACHE_URL`, which
defaults to `https://native-toolchain.s3.amazonaws.com/thirdparty-cache` (that is,
`s3://native-toolchain/thirdparty-cache`). Set it to another URL to use a different
cache, or to empty to always build locally.

Building the whole toolchain from scratch takes several hours (most of it LLVM, gcc and
Kudu). With a populated binary cache, it takes about as long as the prebuilt download.

## Building packages by hand

`thirdparty/build.py` drives the same machinery. Source `bin/impala-config.sh` first:

    thirdparty/build.py                  # everything bootstrap_toolchain.py would install
    thirdparty/build.py snappy thrift    # specific packages (plus what they need)
    thirdparty/build.py thrift=0.11.0-p5 # a specific version
    thirdparty/build.py --print-keys     # cache keys and install status
    thirdparty/build.py --explain orc    # everything that goes into orc's cache key
    thirdparty/build.py --graph          # the dependency graph
    thirdparty/build.py --force glog     # rebuild even if installed or cached
    thirdparty/build.py --keep-scratch glog   # keep the build tree for debugging

`build.py` installs into `IMPALA_TOOLCHAIN_PACKAGES_HOME`. Outside inline mode, set that
variable explicitly so the prebuilt packages aren't overwritten.

Build logs go to `$IMPALA_TOOLCHAIN/thirdparty-build/logs/`. When a build fails, the last
lines of its logs are printed.

## How it works

* `tp/manifest.py` lists the packages, their recipe scripts and their dependencies. The
  versions are the `IMPALA_<PKG>_VERSION` variables in `bin/impala-config.sh`, which
  remain the single source of truth. A dependency is always built at the version
  configured for it.
* Every package depends implicitly on binutils, gcc and cmake. The exceptions are
  binutils, gcc and gdb, which are built with the OS compiler, and cmake, which is built
  with the toolchain gcc.
* Each package has a **cache key**, a sha256 computed in `tp/keys.py` over:
  * its recipe files and the matching patches;
  * the shared shell files `functions.sh` and `env.sh`, which define the compiler flags;
  * the pinned source checksums;
  * the recipe invocation;
  * the platform (architecture, OS label, libc);
  * the keys of its dependencies.

  Any change to these inputs produces a new key, so nobody has to bump a version by hand
  for a rebuild to happen. Changing `env.sh` or gcc rebuilds everything.
  Parallelism, ccache and directory locations are not part of the key.
* `tp/builder.py` installs a package as follows:
  1. If it is already installed, there is nothing to do. The
     `toolchain_package_version.txt` marker of an installed package contains
     `inline-<key>`.
  2. Otherwise, use an artifact from the local cache
     (`$IMPALA_TOOLCHAIN/thirdparty-cache`) or the remote cache
     (`IMPALA_TOOLCHAIN_CACHE_URL`).
  3. Otherwise, install its dependencies in the same way, then run its recipe in a
     scrubbed environment from a fresh scratch copy of exactly the hashed files, and
     archive the result into the local cache.

  So only packages that are missing from the caches are built. The dependencies needed
  to build them are fetched from the cache when possible (downloaded and unpacked in
  parallel, before any build starts), and a package that is fetched never needs its
  build-only dependencies. For example, if orc is cached but snappy is not,
  `build.py orc snappy` fetches orc, plus binutils, gcc and cmake for building snappy,
  and builds only snappy.

  Recipes build directly into the packages directory, because they find dependencies
  as `$BUILD_DIR/<dep>-<version>`.
* Every package includes `toolchain-build-info.json`, recording where and how it was
  built (host compiler, JDK, Impala commit).

## Sources

Source archives are downloaded from `IMPALA_THIRDPARTY_SOURCE_URL` into
`$IMPALA_TOOLCHAIN/thirdparty-src`, which defaults to the native-toolchain source mirror.
They are verified against `sources.sha256`. Git sources (ninja, abseil-cpp,
cloudflarezlib, tcmalloc, breakpad, kudu) are checked out at the commits pinned in
`sources.git`. A build fails if a source is not pinned or does not match its pin. To pin
a new source, build with `--allow-unpinned-sources`: the line to add is printed. Then
verify the checksum against upstream before committing it.

Some builds need network access beyond fetching sources: arrow fetches its bundled
dependencies, kudu builds its own thirdparty and runs gradle, and hadoop-client runs
maven.

## Binary cache

Artifacts are stored as
`<cache>/v1/<arch>/<os label>/<name>/<name>-<version>-<key prefix>.tar.gz`, plus a
`.sha256` sidecar that is written last. The remote cache is read with plain HTTP(S) GETs;
a `file://` URL also works, for example for a shared filesystem.

Archives must not contain absolute symlinks or symlinks outside the packages directory.
Kudu's web resources are copied with symlinks dereferenced so they remain usable after
the build tree is removed. Its relative `bin/` symlinks to `sbin/` are preserved.

Existing artifacts are never overwritten: uploads are conditional writes
(`If-None-Match: *`), which S3 rejects for existing objects. **Only trusted, post-merge
CI jobs may upload.** A change under review controls this driver, so it could publish a
tampered artifact under the key of an unmodified package.

## Publishing to the binary cache

`bin/jenkins/populate-toolchain-cache.sh` is the intended uploader. Run it for each
supported platform (OS label and architecture). It builds every package that is missing
from the cache, without access to the upload credentials, and then uploads exactly the
artifacts of that build from the host with `upload-cache.py`. That script takes the list
printed by `build.py --print-artifacts` and skips artifacts that already exist in S3.
`IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL` may list several space-separated `s3://` URLs, e.g. to
also publish to a mirror in another region; the first should be the cache that
`IMPALA_TOOLCHAIN_CACHE_URL` reads from.

Packages should be built in the builder images in `docker/` (set
`TOOLCHAIN_DOCKER_IMAGE`, e.g. `impala-toolchain-redhat9`; build the images with
`docker/build-images.py`). Images give two guarantees:

* The result doesn't depend on which development packages happen to be installed on the
  build host.
* Packages are built at the same fixed path (`/toolchain`) on every host.

Artifacts contain the absolute path of the packages directory they were built in (in
`.pc`, `.la` and CMake files), just like prebuilt packages do. `docker/in-docker.py` runs
`build.py` in an image and can also be used by hand, e.g.
`thirdparty/docker/in-docker.py impala-toolchain-ubuntu2404 --print-keys`.

Without `TOOLCHAIN_DOCKER_IMAGE`, the packages are built directly on the host. Then build
at a fixed `IMPALA_TOOLCHAIN` path, on hosts set up with
`INSTALL_TOOLCHAIN_BUILD_DEPS=true bin/bootstrap_system.sh`.

For ad hoc uploads, `build.py` can also upload as it builds, with
`IMPALA_TOOLCHAIN_CACHE_UPLOAD=true` and `IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL=s3://...`
(optionally `IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE`) or with `build.py --upload s3://...`.
Recipes never get `AWS_*` variables, but they do run with access to the credentials
available on the host, such as the AWS CLI configuration in `$HOME`.

## Adding or changing a package

1. Edit the recipe in `source/<pkg>/`. Add patches as
   `source/<pkg>/<pkg>-<version>-patches/` and bump the `-pN` suffix of the version in
   `bin/impala-config.sh`, since the recipe applies the first N patches.
2. For a new package or version, add it to `tp/manifest.py` (including its dependencies)
   and pin its sources.
3. Run `thirdparty/build.py <pkg>` and
   `bin/impala-py.test tests/infra/test_thirdparty_toolchain.py`.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `IMPALA_TOOLCHAIN_SOURCE` | `prebuilt` | `prebuilt` or `inline` |
| `IMPALA_TOOLCHAIN_CACHE_URL` | `https://${IMPALA_TOOLCHAIN_HOST}/thirdparty-cache` | Remote binary cache base URL (`s3://native-toolchain/thirdparty-cache`); empty disables it |
| `IMPALA_TOOLCHAIN_ALLOW_BUILD` | `true` | If false, a cache miss is an error |
| `IMPALA_THIRDPARTY_SOURCE_URL` | `https://${IMPALA_TOOLCHAIN_HOST}/source` | Source mirror |
| `IMPALA_TOOLCHAIN_LOCAL_CACHE` | `$IMPALA_TOOLCHAIN/thirdparty-cache` | Local binary cache |
| `IMPALA_THIRDPARTY_SOURCE_CACHE` | `$IMPALA_TOOLCHAIN/thirdparty-src` | Source cache |
| `IMPALA_THIRDPARTY_SCRATCH_DIR` | `$IMPALA_TOOLCHAIN/thirdparty-build` | Build trees and logs (LLVM needs tens of GB) |
| `IMPALA_THIRDPARTY_SYSTEM_PATH` | `/usr/local/sbin:...:/bin` | `PATH` given to recipes |
| `IMPALA_THIRDPARTY_VERIFY_SOURCES` | `true` | If false, unpinned sources only warn |
| `IMPALA_TOOLCHAIN_CACHE_UPLOAD` | `false` | Upload built artifacts |
| `IMPALA_TOOLCHAIN_CACHE_UPLOAD_URL` | (none) | `s3://bucket/prefix` to upload to |
| `IMPALA_TOOLCHAIN_CACHE_AWS_PROFILE` | (none) | AWS CLI profile for uploads |
| `CCACHE_DIR` | `~/.ccache` | ccache is used when installed |
