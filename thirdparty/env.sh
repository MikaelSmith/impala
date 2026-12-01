#!/usr/bin/env bash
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

# Sets up the build environment for a single toolchain package recipe. Replaces the
# init.sh / init-compiler.sh scripts of the native-toolchain project. Unlike those, it
# never builds anything itself: binutils, gcc and cmake are ordinary packages that the
# driver (thirdparty/tp/builder.py) builds or fetches before any package needing them.
#
# The driver runs every recipe in a scrubbed environment and provides:
#  - SOURCE_DIR: scratch copy of thirdparty/ containing only this package's recipe
#  - BUILD_DIR: the packages directory (IMPALA_TOOLCHAIN_PACKAGES_HOME)
#  - THIRDPARTY_PACKAGE: name of the package being built
#  - THIRDPARTY_COMPILER: 'system' (binutils, gcc, gdb), 'bootstrap' (cmake: toolchain
#    gcc but no toolchain cmake) or 'toolchain' (everything else)
#  - <PKG>_VERSION for this package and every declared dependency
#  - BUILD_THREADS, DEBUG, USE_CCACHE, CCACHE_DIR, THIRDPARTY_SOURCE_* (see functions.sh)
#
# Exports, in addition: ARCH_NAME, CONFIGURE_FLAG_BUILD_SYS, SYSTEM_GCC_VERSION, CC, CXX,
# CFLAGS, CXXFLAGS, LDFLAGS, PATH.

set -euo pipefail

: ${SOURCE_DIR:?SOURCE_DIR must be set}
: ${BUILD_DIR:?BUILD_DIR must be set}
: ${THIRDPARTY_COMPILER:?THIRDPARTY_COMPILER must be set}
: ${THIRDPARTY_PACKAGE:?THIRDPARTY_PACKAGE must be set}
: ${DEBUG=0}
: ${BUILD_THREADS=$(getconf _NPROCESSORS_ONLN)}
: ${USE_CCACHE=auto}
: ${CCACHE_DIR=$HOME/.ccache}
export DEBUG BUILD_THREADS CCACHE_DIR
# Hash the compiler binary rather than relying on its mtime.
export CCACHE_COMPILERCHECK=content
export CCACHE_COMPRESS=1

if [[ $DEBUG -eq 1 ]]; then
  set -x
fi

source "$SOURCE_DIR/functions.sh"
prepare_build_dir

if [[ "$USE_CCACHE" == "auto" ]]; then
  if command -v ccache > /dev/null; then USE_CCACHE=1; else USE_CCACHE=0; fi
fi
export USE_CCACHE

export ARCH_NAME=$(uname -m)

if [[ "$ARCH_NAME" == "aarch64" ]]; then
  export CONFIGURE_FLAG_BUILD_SYS="--build=aarch64-unknown-linux-gnu"
  ARCH_FLAGS="-march=armv8-a"
else
  export CONFIGURE_FLAG_BUILD_SYS=
  ARCH_FLAGS="-m64 -mno-avx2"
fi

export SYSTEM_GCC_VERSION=$(gcc -dumpversion)

# binutils (assembler, linker) from the toolchain is used by everything except
# binutils itself.
if [[ "$THIRDPARTY_PACKAGE" != "binutils" ]]; then
  : ${BINUTILS_VERSION:?BINUTILS_VERSION must be set}
  PATH="$BUILD_DIR/binutils-$BINUTILS_VERSION/bin:$PATH"
fi

if [[ "$THIRDPARTY_COMPILER" == "system" ]]; then
  # Build with the OS compiler and OS libraries. Recipes set their own CFLAGS.
  if [[ $USE_CCACHE -ne 0 ]]; then
    CC_WRAPPER=$(setup_ccache $(which gcc))
    setup_ccache $(which g++) > /dev/null
    PATH="$(dirname $CC_WRAPPER):$PATH"
  fi
  export CFLAGS="${CFLAGS:-}"
  export CXXFLAGS="${CXXFLAGS:-}"
  export LDFLAGS="${LDFLAGS:-}"
elif [[ "$THIRDPARTY_COMPILER" == "bootstrap" || \
        "$THIRDPARTY_COMPILER" == "toolchain" ]]; then
  : ${GCC_VERSION:?GCC_VERSION must be set}
  CC="$BUILD_DIR/gcc-$GCC_VERSION/bin/gcc"
  CXX="$BUILD_DIR/gcc-$GCC_VERSION/bin/g++"
  [[ -x "$CC" && -x "$CXX" ]] || die "ERROR: toolchain gcc not found at $CC"

  # Add rpath to all binaries we produce that points to the ../lib/ subdirectory relative
  # to the output binaries or libraries. Need to include versions with both $ORIGIN and
  # $$ORIGIN to work around autotools and CMake projects inconsistently escaping LDFLAGS
  # values. We always get the expected "$ORIGIN/" rpaths in produced binaries, but we also
  # get a bad rpath in each binary: either starting with "$$ORIGIN/" or "RIGIN/". The bad
  # rpaths are ignored by the dynamic linker and are harmless.
  FULL_RPATH="-Wl,-rpath,'\$ORIGIN/../lib64',-rpath,'\$\$ORIGIN/../lib64'"
  FULL_RPATH="${FULL_RPATH},-rpath,'\$ORIGIN/../lib',-rpath,'\$\$ORIGIN/../lib'"
  FULL_LPATH="-L$BUILD_DIR/gcc-$GCC_VERSION/lib64"
  LDFLAGS="$ARCH_FLAGS $FULL_RPATH $FULL_LPATH"
  # -g1 enables basic debug information for backtraces
  # -gz enables compression of debug information
  # -gdwarf-4 sets the DWARF version to 4. It is better to be explicit about the DWARF
  #     version because newer compilers default to DWARF 5.
  CFLAGS="$ARCH_FLAGS -fPIC -O3 -g1 -gz -gdwarf-4"
  CXXFLAGS="$CFLAGS"
  if [[ $USE_CCACHE -ne 0 ]]; then
    CC=$(setup_ccache $CC)
    CXX=$(setup_ccache $CXX)
    PATH="$(dirname $CC):$(dirname $CXX):$PATH"
  fi
  export CC CXX CFLAGS CXXFLAGS LDFLAGS

  if [[ "$THIRDPARTY_COMPILER" == "toolchain" ]]; then
    : ${CMAKE_VERSION:?CMAKE_VERSION must be set}
    PATH="$BUILD_DIR/cmake-$CMAKE_VERSION/bin:$PATH"
  fi
else
  die "ERROR: unknown THIRDPARTY_COMPILER=$THIRDPARTY_COMPILER"
fi
export PATH
