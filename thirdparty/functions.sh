#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Exit on non-true return value
set -e
# Exit on reference to uninitialized variable
set -u

set -o pipefail

# Pushd and popd print the directory stack by default. Silence this or produce more helpful
# output depending on debug mode.
function pushd() {
  if [[ $DEBUG -ne 0 ]]; then
    echo "Entering directory $1"
  fi
  command pushd $1 > /dev/null
}

function popd() {
  if [[ $DEBUG -ne 0 ]]; then
    echo "Returning to directory $(dirs -1)"
  fi
  command popd > /dev/null
}

# Source archives are fetched from a mirror, cached persistently and verified against
# pinned checksums. The driver (thirdparty/tp/builder.py) sets:
#  - THIRDPARTY_SOURCE_URL: base URL of the source mirror
#  - THIRDPARTY_SOURCE_CACHE: persistent directory caching downloaded sources
#  - THIRDPARTY_SOURCES_SHA256: file pinning '<sha256>  <pkg>/<file>' entries
#  - THIRDPARTY_SOURCES_GIT: file pinning '<commit>  <pkg>/<dir>' entries
#  - THIRDPARTY_VERIFY_SOURCES: 1 (default) fails on unpinned sources, 0 only warns

# Prints the pinned value (first column) for <pkg>/<name> in the given pin file.
function lookup_source_pin() {
  local PIN_FILE=$1
  local REL=$2
  if [[ -f "$PIN_FILE" ]]; then
    awk -v rel="$REL" '$1 !~ /^#/ && $2 == rel { print $1; exit }' "$PIN_FILE"
  fi
}

# Fails (or warns, if THIRDPARTY_VERIFY_SOURCES=0) about a source with no pin.
function unpinned_source() {
  local MSG="$1"
  if [[ "${THIRDPARTY_VERIFY_SOURCES:-1}" -eq 0 ]]; then
    echo "WARNING: $MSG" >&2
  else
    die "ERROR: $MSG"
  fi
}

# Downloads a given source archive from the source mirror into the persistent source
# cache, verifies its checksum and links it into the target folder.
# Usage: download_dependency <package> <file name> <target folder>
function download_dependency() {
  local REL="${1}/${2}"
  local CACHED="${THIRDPARTY_SOURCE_CACHE}/${REL}"
  local EXPECTED=$(lookup_source_pin "${THIRDPARTY_SOURCES_SHA256}" "$REL")
  if [[ ! -f "$CACHED" ]]; then
    mkdir -p "$(dirname "$CACHED")"
    # The cache is shared by builds in containers, whose PIDs can collide, so the
    # temporary name must not be based on $$.
    local TMP=$(mktemp -u "${CACHED}.tmp.XXXXXX")
    download_url "${THIRDPARTY_SOURCE_URL}/${REL}" "$TMP"
    mv "$TMP" "$CACHED"
  fi
  local ACTUAL=$(sha256sum "$CACHED" | awk '{print $1}')
  if [[ -z "$EXPECTED" ]]; then
    unpinned_source "No checksum for source ${REL}. If it is trusted, add this line to \
thirdparty/sources.sha256:
${ACTUAL}  ${REL}"
  elif [[ "$ACTUAL" != "$EXPECTED" ]]; then
    rm -f "$CACHED"
    die "ERROR: Checksum mismatch for source ${REL}: expected ${EXPECTED}, got ${ACTUAL}"
  fi
  mkdir -p "${3}"
  ln -sfn "$CACHED" "${3}/${2}"
}

# Downloads a URL (first arg) to a given location (second arg). If a file already exists
# at the location, the download will not be attempted.
function download_url() {
  local URL=$1
  local OUTPUT_PATH="${2-$(basename $URL)}"
  if [[ ! -f "$OUTPUT_PATH" ]]; then
    curl --fail --location --silent --show-error --retry 3 -o "$OUTPUT_PATH" "$URL" || {
      rm -f "$OUTPUT_PATH"
      die "ERROR: Failed to download $URL"
    }
  fi
}

# Checks out a pinned commit of a git repository into <target dir> (relative to the
# current directory). The commit is pinned in THIRDPARTY_SOURCES_GIT under
# '<package>/<basename of target dir>'. <ref> (a tag, branch or commit) is only used to
# report the commit to pin when no pin exists, and to check that an abbreviated commit
# matches the pin. Clones are cached under THIRDPARTY_SOURCE_CACHE/git.
# Usage: fetch_git_source <target dir> <repository url> <ref>
function fetch_git_source() {
  local TARGET=$1
  local URL=$2
  local REF=$3
  local REL="${PACKAGE}/$(basename "$TARGET")"
  local MIRROR="${THIRDPARTY_SOURCE_CACHE}/git/${REL}.git"
  if [[ ! -d "$MIRROR" ]]; then
    mkdir -p "$(dirname "$MIRROR")"
    local TMP=$(mktemp -d "${MIRROR}.tmp.XXXXXX")
    git clone --quiet --mirror "$URL" "$TMP"
    # Another build may have created the mirror meanwhile; keep that one.
    mv -T "$TMP" "$MIRROR" 2> /dev/null || rm -rf "$TMP"
  fi
  local COMMIT=$(lookup_source_pin "${THIRDPARTY_SOURCES_GIT}" "$REL")
  # If the requested ref is a (possibly abbreviated) commit, the pin must match it.
  if [[ -n "$COMMIT" && "$REF" =~ ^[0-9a-f]{7,40}$ && "$COMMIT" != "$REF"* ]]; then
    die "ERROR: ${REL} requests commit ${REF}, but thirdparty/sources.git pins ${COMMIT}"
  fi
  if [[ -z "$COMMIT" ]]; then
    git -C "$MIRROR" fetch --quiet --tags origin
    COMMIT=$(git -C "$MIRROR" rev-parse --verify "${REF}^{commit}")
    unpinned_source "No pinned commit for git source ${REL}. If it is trusted, add this \
line to thirdparty/sources.git:
${COMMIT}  ${REL}"
  fi
  if ! git -C "$MIRROR" cat-file -e "${COMMIT}^{commit}" 2> /dev/null; then
    git -C "$MIRROR" fetch --quiet --tags origin
  fi
  rm -rf "$TARGET"
  git clone --quiet --no-checkout "$MIRROR" "$TARGET"
  git -C "$TARGET" -c advice.detachedHead=false checkout --quiet "$COMMIT"
  local ACTUAL=$(git -C "$TARGET" rev-parse HEAD)
  [[ "$ACTUAL" == "$COMMIT" ]] || \
      die "ERROR: ${REL}: checked out ${ACTUAL}, expected ${COMMIT}"
}

# Verifies that all required directories exist. BUILD_DIR is the directory packages
# are installed into (IMPALA_TOOLCHAIN_PACKAGES_HOME) and must be set by the caller.
function prepare_build_dir() {
  : ${BUILD_DIR:?BUILD_DIR must be set}
  export BUILD_DIR
  mkdir -p "$BUILD_DIR"

  # Create a check directory containing a sentry file for each package
  mkdir -p $SOURCE_DIR/check
}

# Wraps the passed in command to either output it to a log file or tee the
# output to stdout and write it to a logfile.
function wrap() {
  if [[ $DEBUG -eq 0 ]]; then
    "$@" >> $BUILD_LOG 2>&1
  else
    "$@" 2>&1 | tee -a $BUILD_LOG
  fi
}

function prepare() {
  PACKAGE="$(basename $1)"; PACKAGE=`echo "${PACKAGE}" | awk '{print tolower($0)}'`
  local UPPER_PACKAGE=`echo "${PACKAGE}" | awk '{print toupper($0)}'`
  PACKAGE_VERSION_VAR="${UPPER_PACKAGE}_VERSION"
  # Replace potential - with _
  PACKAGE_VERSION_VAR="${PACKAGE_VERSION_VAR//-/_}"
  PACKAGE_VERSION="${!PACKAGE_VERSION_VAR}"

  # Regex to match patch level
  patch_regex="(.*)-p([[:digit:]]+)$"

  # Extract the patch level
  if [[ $PACKAGE_VERSION =~ $patch_regex ]]; then
    PATCH_LEVEL="${BASH_REMATCH[2]}"
    PATCH_VERSION="-p${PATCH_LEVEL}"
    PACKAGE_VERSION="${BASH_REMATCH[1]}"
  else
    PATCH_LEVEL=
    PATCH_VERSION=
  fi

  PACKAGE_STRING="$PACKAGE-$PACKAGE_VERSION"

  # Export these variables so that they are accessible to build scripts.
  export PACKAGE PACKAGE_VERSION PACKAGE_STRING PATCH_LEVEL PATCH_VERSION
}



# Build helper function that extracts a package archive, applies any patches,
# and sets the necessary environment variables that can be used to build.
# This is a wrapper around setup_extracted_package_build() that extracts
# the appropriate archive, then calls setup_extracted_package_build().
# If <archive file> is specified, extract that archive, otherwise attempt to
# find based on the package name and version.
# If <extracted archive dir> and <target dir> are both provided, assume that the
# archive unpacks to the first directory and move it to <target dir>.
# If PATCH_DIR is set, look in that directory for patches. Otherwise look in
# "<package name>-<package version>-patches"
# Usage: setup_package_build <package name> <package version> [<archive file>
#                            [<extracted archive dir> [<target dir>
#                            [<extract command>]]]]
function setup_package_build() {
  local PKG_NAME=$1
  local PKG_VERSION=$2
  local ARCHIVE=${3-}
  local EXTRACTED_DIR=${4-}
  local TARGET_DIR=${5-"$EXTRACTED_DIR"}

  echo "#######################################################################"
  echo "# Building: ${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}"

  cd $SOURCE_DIR/source/$PKG_NAME

  # Extract the sources
  if [ ! -z "$ARCHIVE" ]; then
    extract_archive $ARCHIVE
    if [ "$EXTRACTED_DIR" != "$TARGET_DIR" ]; then
      # Remove any existing directory
      rm -rf "$TARGET_DIR"
      mv "$EXTRACTED_DIR" "$TARGET_DIR"
    fi
    DIR=$TARGET_DIR
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.tar.gz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.tar.gz
    DIR=${PKG_NAME}-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.tgz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.tgz
    DIR=${PKG_NAME}-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.src.tar.gz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.src.tar.gz
    DIR=${PKG_NAME}-${PKG_VERSION}.src
  elif [ -f $PKG_NAME-src-${PKG_VERSION}.tar.gz ]; then
    extract_archive $PKG_NAME-src-${PKG_VERSION}.tar.gz
    DIR=$PKG_NAME-src-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.tar.xz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.tar.xz
    DIR=${PKG_NAME}-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.xz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.xz
    DIR=${PKG_NAME}-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.src.tar.xz ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.src.tar.xz
    DIR=${PKG_NAME}-${PKG_VERSION}.src
  elif [ -f $PKG_NAME-src-${PKG_VERSION}.tar.xz ]; then
    extract_archive $PKG_NAME-src-${PKG_VERSION}.tar.xz
    DIR=$PKG_NAME-src-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.tar.bz2 ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.tar.bz2
    DIR=${PKG_NAME}-${PKG_VERSION}
  elif [ -f ${PKG_NAME}-${PKG_VERSION}.zip ]; then
    extract_archive ${PKG_NAME}-${PKG_VERSION}.zip
    DIR=${PKG_NAME}-${PKG_VERSION}
  else
    DIR=${PKG_NAME}-${PKG_VERSION}
  fi


  # Depending how ugly things are packaged we might have directories that are different
  # from the archive name, looking at you boost
  RDIR="${DIR//-/_}"; RDIR="${RDIR//./_}"
  FINAL_DIR=
  if [ -d "$DIR" ]; then
    FINAL_DIR=$DIR
  elif [ -d "${RDIR}" ]; then
    FINAL_DIR=$RDIR
  else
    FINAL_DIR=$PKG_NAME
  fi

  setup_extracted_package_build $PKG_NAME $PKG_VERSION $FINAL_DIR
}

# Build helper function that applies any patches to an package and sets the
# necessary environment variables that can be used to build. This works
# on a package that has already been extracted from an archive. Most
# packages should look to use setup_package_build() rather than this function.
# If PATCH_DIR is set, look in that directory for patches. Otherwise look in
# "<package name>-<package version>-patches"
# Usage: setup_extracted_package_build <package name> <package version>
#                                      <extracted archive dir>
function setup_extracted_package_build() {
  local PKG_NAME=$1
  local PKG_VERSION=$2
  local DIR_NAME=$3

  LOCAL_INSTALL=$BUILD_DIR/${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}
  BUILD_LOG=$SOURCE_DIR/check/${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}.log

  # The specified directory is relative to the package source directory
  cd $SOURCE_DIR/source/$PKG_NAME
  pushd $DIR_NAME

  # Apply patches for this package
  if [[ -n "$PATCH_VERSION" ]]; then
    : ${PATCH_DIR="$SOURCE_DIR/source/${PKG_NAME}/${PKG_NAME}-${PKG_VERSION}-patches"}

    apply_patches ${PATCH_LEVEL} ${PATCH_DIR}

    # Once the patches are applied, move the directory to the correct name
    # with the patch level in the name
    popd
    if [[ -d $DIR_NAME$PATCH_VERSION ]]; then
      # Move away old directory from previous run
      i=0
      while true; do
        if [[ -d $DIR_NAME$PATCH_VERSION.bak$i ]]; then
          ((++i))
          continue
        fi
        mv $DIR_NAME$PATCH_VERSION $DIR_NAME$PATCH_VERSION.bak$i
        break
      done
    fi
    mv $DIR_NAME $DIR_NAME$PATCH_VERSION
    pushd $DIR_NAME$PATCH_VERSION
  fi
}

# Build helper function that creates symbolic links to the required gcc runtime
# libraries and creates a check-point file to signal a successful build. Packaging,
# caching and uploading the result is done by the driver (thirdparty/tp/builder.py).
# Usage: finalize_package_build <package name> <package version>
function finalize_package_build() {
  local PKG_NAME=$1
  local PKG_VERSION=$2

  local PKG_BUILD_DIRNAME=${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}

  if [[ $PKG_NAME != 'gcc' && $PKG_NAME != 'binutils' && $PKG_NAME != 'gdb' ]]; then
    pushd "$BUILD_DIR"
    # Add symlinks to required libraries.
    # Make sure that libstdc++ and libgcc are linked where they will be on the RPATH.
    # We need to use relative paths here to get relative symlinks.
    symlink_required_libs gcc-${GCC_VERSION}/lib64 "$PKG_BUILD_DIRNAME"
    popd
  fi

  touch $SOURCE_DIR/check/${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}
  echo "# Build Complete ${PKG_NAME}-${PKG_VERSION}${PATCH_VERSION}"
  echo "#######################################################################"
}


# Returns success if the package has not been built in this scratch directory yet. The
# driver (thirdparty/tp/builder.py) decides which packages need to be built.
function needs_build_package() {
  [[ ! -f $SOURCE_DIR/check/${PACKAGE_STRING}${PATCH_VERSION} ]]
}

# Check the package_name-version-patches directory and apply patches
# depending on patch-level. Patches must be prepared that they can be
# applied directly on the extracted source tree from within the source
# (-p2 / -p1).
# Usage: apply_patches <patch level> <directory with patches>
function apply_patches() {
  local PATCH_LEVEL=$1
  local PATCH_DIR=$2
  echo "Apply patches up to ${PATCH_LEVEL}"
  PATCH_NUM=1
  if [[ -d "$PATCH_DIR" ]]; then
    for p in `find -L "$PATCH_DIR" -type f | sort`; do
      echo "Applying patch ${PATCH_NUM}...${p}"
      set +e
      # Check if patch can be applied at -p2 first, then p1
      patch --verbose -p2 < $p >> $BUILD_LOG 2>&1
      RET_VAL=$?
      set -e
      if [[ $RET_VAL -ne 0 ]]; then
        patch --verbose -p1 < $p >> $BUILD_LOG 2>&1
      fi
      PATCH_NUM=$(($PATCH_NUM + 1))
      if [[ $PATCH_NUM -gt $PATCH_LEVEL ]]; then
        echo "All required patches applied."
        return 0
      fi
    done
  fi
  if [[ $PATCH_NUM -le $PATCH_LEVEL ]]; then
    echo "Expected to find at least $PATCH_LEVEL patches in directory $PATCH_DIR but" \
         "only found $(($PATCH_NUM - 1))"
    return 1
  fi
}


# Helper to extract archives of various types into current directory.
function extract_archive() {
  local ARCHIVE=$1
  case "$ARCHIVE" in
    *.tar.gz | *.tgz | *.parcel)
      tar xzf "$ARCHIVE"
      ;;
    *.tar.bz2)
      tar jxf "$ARCHIVE"
      ;;
    *.xz)
      tar xJf "$ARCHIVE"
      ;;
    *.zip)
      unzip -qo "$ARCHIVE"
      ;;
    *)
      echo "Did not recognise archive extension: $ARCHIVE"
      return 1
      ;;
  esac
}

# Adds the toolchain gcc library directory to LD_LIBRARY_PATH if the toolchain gcc
# version is newer than the system gcc version.
#
# This should be called by the build of the various components - cmake, flatbuffers,
# kudu, etc - that invoke binaries they built during their builds. The dynamic linker
# needs to be able to find the correct versions of libgcc.so, libstdc++.so, etc. We
# usually rely on setting the rpath in the binary and symlinking those libraries, but
# in this case the libraries are not symlinked until after the component build
# completes, so the dynamic linker needs LD_LIBRARY_PATH to locate them.
#
# GCC's libraries are backwards compatible, so we need the version check to pick
# the library version that will work for both toolchain binaries and any system binaries
# that are invoked during builds.
function add_gcc_to_ld_library_path() {
  local gcc_version=$(gcc -dumpversion)
  local older_version=$(echo -e "$gcc_version\n$SYSTEM_GCC_VERSION" |
                        sort --version-sort | head -n1)
  if [[ "$older_version" == "$SYSTEM_GCC_VERSION" ]]
  then
    if [[ -z "${LD_LIBRARY_PATH:-}" ]]; then
      LD_LIBRARY_PATH=""
    else
      LD_LIBRARY_PATH=":${LD_LIBRARY_PATH}"
    fi
    export LD_LIBRARY_PATH="$BUILD_DIR/gcc-$GCC_VERSION/lib64${LD_LIBRARY_PATH}"
  fi
}

# Wrap the given compiler in a script that executes ccache. Return the
# wrapped script.
#
# This function is a no-op if the given compiler is already ccache.
function setup_ccache() {
  local ORIG_COMPILER="$1"
  if ! which ccache &> /dev/null; then
    >&2 echo "USE_CCACHE was enabled but ccache is not in PATH"
    exit 1
  fi
  # We're already a symlink to ccache, nothing to do here.
  if readlink $ORIG_COMPILER|grep -q ccache; then
    return 0
  fi

  mkdir -p $CCACHE_DIR
  mkdir -p $SOURCE_DIR/ccache-bin
  local RET=$SOURCE_DIR/ccache-bin/$(basename $ORIG_COMPILER)
  # Setting CC='ccache gcc' causes some programs to try to execute `ccache gcc`,
  # which fails. Since we set our CC variable, we can't rely on PATH ordering
  # to tell ccache about our compiler, so we create our own CC wrapper which is
  # then added to the PATH by the caller.
  printf "#!/bin/sh\nexec ccache $ORIG_COMPILER "'"$@"\n' > "$RET"
  chmod 770 "$RET"
  echo $RET
}

# Usage: symlink_required_libs <src build dir> <dst build dir>
# Finds all shared objects under the src build dir required by shared objects or
# executables in the dst build dir and add symlinks to the required libraries in
# the ../lib/ directory relative to the binary that requires the library, where
# it will on the rpath for the binary. Both paths provided must be relative paths.
# The symlink constructed will be a relative symlink, so will work when the build
# directory is placed in a different location.
function symlink_required_libs() {
  local src_dir=$1
  local dst_dir=$2
  local src_libs=$(find "$src_dir" -name '*.so*')

  local executables=$(find "$dst_dir" -perm '/u=x,g=x,o=x' -type f)
  local shared_libs=$(find "$dst_dir" -name '*.so*')

  local file
  for file in $executables $shared_libs; do
    # Get the required libraries. If this is not a binary executable, this command fails
    # and we can skip over the file.
    if ! local required_libs=$(objdump -p "$file" 2>/dev/null | grep NEEDED | awk '{print $2}')
    then
      continue
    fi

    # Check for matches using a naive N^2 algorithm with a basic fast-path optimization
    local required_lib
    local src_lib
    for required_lib in $required_libs; do
      # Calculate the lib directory for the $dst_dir (i.e. the directory that we would put
      # the symlink in if we decided we needed it)
      local dst_lib_dir=$(calc_dst_lib_dir $(dirname $file))

      # Fast path: If the required library is already in the $dst_lib_dir, then we can
      # bail out early.
      #
      # This can happen if we already symlinked the library into $dst_lib_dir or it can
      # happen if a shared library has a dependency on another shared library in the
      # same directory (i.e. libfoo_a.so depends on libfoo_b.so).
      #
      # This fast path makes a large difference for Abseil, as it has many shared
      # libraries that depend on each other.
      if [[ -f "$dst_lib_dir/$required_lib" ]]; then
        # If the $dst_lib_dir already has an entry for the required library, then we can
        # bail out early.
        continue
      fi

      # Slow path: Look through the list of source libraries to find a match
      for src_lib in $src_libs; do
        if [[ "$(basename $src_lib)" = "$required_lib" ]]; then
          # We found a dependency.
          symlink_lib "$src_lib" "$file"
          break
        fi
      done
    done
  done
}

# Usage: calc_relpath <src> <dst>
# Calculate and print to stdout the relative path from <src> to <dst>.
function calc_relpath() {
  local src=$1
  local dst=$2
  realpath --relative-to="$dst" "$src"
}

function calc_dst_lib_dir() {
  local dst_dir=$1
  if [[ "$(basename "$dst_dir")" == "lib" ]]; then
    # Don't insert extraneous ../lib
    echo "$dst_dir"
  else
    echo "$dst_dir/../lib"
  fi
}

# Usage: symlink_lib <src lib> <binary>
# Create a relative symlink to <src lib> where it will on the rpath of <binary>.
# <src lib> and <binary> must be relative paths from the current directory.
function symlink_lib() {
  local src_lib=$1
  local binary=$2
  local binary_dir="$(dirname "$binary")"

  # The lib/ subfolder is on the rpath of all binaries. Add a symlink there.
  local dst_lib_dir=$(calc_dst_lib_dir "$binary_dir")
  local src_lib_rel_path=$(calc_relpath "$src_lib" "$dst_lib_dir")

  # Add the symlink if not already present.
  mkdir -p "$dst_lib_dir"
  pushd "$dst_lib_dir"
  local lib_name="$(basename "$src_lib")"
  # Create a symlink if the library (or a symlink to it) is not present.
  [[ -e "$lib_name" ]] || ln -s "${src_lib_rel_path}" "$lib_name"
  if [[ ! -e "$lib_name" ]]; then
    echo "Broken symlink $lib_name in $(pwd)"
    return 1
  fi
  popd
}

# Print a message to standard error and exit with a non-zero status.
function die() {
  printf '%s\n' "$1" >&2
  exit 1
}
