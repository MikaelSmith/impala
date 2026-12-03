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

"""The toolchain packages that can be built inline, and their dependencies.

Versions come from the IMPALA_<PKG>_VERSION variables in bin/impala-config.sh, which
remain the single source of truth. A dependency is always built at the version
configured for it there.

Every package is built by thirdparty/source/<name>/<script> (imported from the
native-toolchain project). The compiler class determines the implicit dependencies:
  system:    built with the OS compiler (binutils, gcc, gdb)
  bootstrap: built with the toolchain gcc, without the toolchain cmake (cmake itself)
  toolchain: built with the toolchain gcc and cmake (everything else)
"""

import re

SYSTEM = "system"
BOOTSTRAP = "bootstrap"
TOOLCHAIN = "toolchain"

# Packages every non-system package implicitly depends on, by compiler class.
IMPLICIT_DEPS = {
  SYSTEM: ["binutils"],
  BOOTSTRAP: ["binutils", "gcc"],
  TOOLCHAIN: ["binutils", "gcc", "cmake"],
}

# Packages that a package built with the toolchain compiler needs at runtime, because
# finalize_package_build() symlinks their shared libraries into it.
RUNTIME_DEPS = {
  SYSTEM: [],
  BOOTSTRAP: ["gcc"],
  TOOLCHAIN: ["gcc"],
}


class Recipe(object):
  """Static description of how to build a package.

  name:            package name; the recipe lives in thirdparty/source/<name>/
  version_vars:    impala-config.sh variables naming the requested versions. The first
                   one is also the version used when another package depends on it.
  default_version: version used if no version variable exists (build-only packages)
  recipe_var:      variable the recipe reads its version from (default <NAME>_VERSION)
  script:          recipe script name, or a function of the version returning it
  args:            arguments passed to the script
  compiler:        SYSTEM, BOOTSTRAP or TOOLCHAIN
  deps:            explicit dependencies (package names)
  platforms:       function (arch, os_label) -> bool, or None for all platforms
  host_env:        host environment variables passed through to the recipe
  pin_dirs:        source pin directories (default: the package name)
  extra_pins:      individual source pins from other directories this recipe uses
  """

  def __init__(self, name, version_vars=None, default_version=None, recipe_var=None,
               script="build.sh", args=(), compiler=TOOLCHAIN, deps=(),
               platforms=None, host_env=(), pin_dirs=None, extra_pins=()):
    assert version_vars or default_version, name
    self.name = name
    self.version_vars = list(version_vars or [])
    self.default_version = default_version
    self.recipe_var = recipe_var or version_var_name(name)
    self._script = script
    self.args = list(args)
    self.compiler = compiler
    self.explicit_deps = list(deps)
    self.platforms = platforms
    self.host_env = list(host_env)
    self.pin_dirs = list(pin_dirs or [name])
    self.extra_pins = list(extra_pins)

  def script(self, version):
    return self._script(version) if callable(self._script) else self._script

  def deps(self):
    """All dependencies, including the implicit compiler dependencies."""
    implicit = [d for d in IMPLICIT_DEPS[self.compiler] if d != self.name]
    return implicit + [d for d in self.explicit_deps if d not in implicit]

  def runtime_deps(self):
    return list(RUNTIME_DEPS[self.compiler])

  def supported(self, arch, os_label):
    return self.platforms is None or self.platforms(arch, os_label)


def version_var_name(name):
  """The version variable read by the recipe of a package, as computed by prepare() in
  functions.sh: upper case with '-' replaced by '_'."""
  return name.upper().replace("-", "_") + "_VERSION"


def base_version(version):
  """Version without the '-pN' patch level suffix."""
  m = re.match(r"^(.*)-p(\d+)$", version)
  return m.group(1) if m else version


def patch_level(version):
  m = re.match(r"^.*-p(\d+)$", version)
  return int(m.group(1)) if m else 0


def _avro_script(version):
  # Avro 1.8+ is the C++ library, older versions are the C library.
  major, minor = [int(x) for x in base_version(version).split(".")[:2]]
  return "build-cpp.sh" if (major, minor) >= (1, 8) else "build.sh"


def _aarch64_only(arch, _os_label):
  return arch == "aarch64"


_RECIPES = [
  # Built with the OS compiler.
  Recipe("binutils", ["IMPALA_BINUTILS_VERSION"], compiler=SYSTEM),
  Recipe("gcc", ["IMPALA_GCC_VERSION"], compiler=SYSTEM),
  Recipe("gdb", ["IMPALA_GDB_VERSION"], compiler=SYSTEM,
         extra_pins=["gcc/gmp-6.1.0.tar.bz2"]),
  # Built with the toolchain gcc.
  Recipe("cmake", ["IMPALA_CMAKE_VERSION"], compiler=BOOTSTRAP),
  # Built with the toolchain gcc and cmake.
  Recipe("ninja", default_version="1.13.2"),
  Recipe("abseil-cpp", ["IMPALA_ABSEIL_CPP_VERSION"]),
  Recipe("arrow", ["IMPALA_ARROW_VERSION"]),
  Recipe("avro", ["IMPALA_AVRO_VERSION"], script=_avro_script),
  Recipe("boost", ["IMPALA_BOOST_VERSION"]),
  Recipe("breakpad", ["IMPALA_BREAKPAD_VERSION"]),
  Recipe("bzip2", ["IMPALA_BZIP2_VERSION"]),
  Recipe("calloncehack", ["IMPALA_CALLONCEHACK_VERSION"]),
  Recipe("cctz", ["IMPALA_CCTZ_VERSION"]),
  Recipe("cloudflarezlib", ["IMPALA_CLOUDFLAREZLIB_VERSION"]),
  Recipe("crcutil", ["IMPALA_CRCUTIL_VERSION"]),
  # The recipe downloads its sources from the CRoaring/ directory of the mirror.
  Recipe("croaring", ["IMPALA_CROARING_VERSION"], pin_dirs=["CRoaring"]),
  Recipe("curl", ["IMPALA_CURL_VERSION"]),
  Recipe("flatbuffers", ["IMPALA_FLATBUFFERS_VERSION"]),
  Recipe("gflags", ["IMPALA_GFLAGS_VERSION"]),
  Recipe("glog", ["IMPALA_GLOG_VERSION"], deps=["gflags"]),
  Recipe("googletest", ["IMPALA_GTEST_VERSION"]),
  Recipe("gperftools", ["IMPALA_GPERFTOOLS_VERSION"]),
  Recipe("hadoop-client", ["IMPALA_HADOOP_CLIENT_VERSION"],
         deps=["protobuf", "snappy", "zlib", "zstd"], platforms=_aarch64_only,
         host_env=["JAVA_HOME"]),
  Recipe("jwt-cpp", ["IMPALA_JWT_CPP_VERSION"]),
  Recipe("kudu", ["IMPALA_KUDU_VERSION"], args=["build"], deps=["boost", "mold"],
         host_env=["JAVA_HOME"]),
  Recipe("libev", ["IMPALA_LIBEV_VERSION"]),
  Recipe("libunwind", ["IMPALA_LIBUNWIND_VERSION"]),
  Recipe("llvm", ["IMPALA_LLVM_VERSION", "IMPALA_LLVM_DEBUG_VERSION",
                  "IMPALA_LLVM_ASAN_VERSION"], deps=["ninja"]),
  Recipe("lz4", ["IMPALA_LZ4_VERSION"]),
  Recipe("mold", ["IMPALA_MOLD_VERSION"]),
  Recipe("openldap", ["IMPALA_OPENLDAP_VERSION"]),
  Recipe("opentelemetry-cpp", ["IMPALA_OPENTELEMETRY_CPP_VERSION"],
         deps=["curl", "protobuf", "zlib"]),
  Recipe("orc", ["IMPALA_ORC_VERSION"],
         deps=["lz4", "protobuf", "snappy", "zlib", "zstd"]),
  Recipe("protobuf", ["IMPALA_PROTOBUF_VERSION"], deps=["abseil-cpp", "zlib"]),
  Recipe("python", ["IMPALA_PYTHON_VERSION"], deps=["bzip2"]),
  Recipe("rapidjson", ["IMPALA_RAPIDJSON_VERSION"]),
  Recipe("re2", ["IMPALA_RE2_VERSION"]),
  Recipe("simdutf", ["IMPALA_SIMDUTF_VERSION"]),
  Recipe("snappy", ["IMPALA_SNAPPY_VERSION"]),
  Recipe("tcmalloc", ["IMPALA_TCMALLOC_VERSION"], deps=["abseil-cpp"]),
  Recipe("thrift", ["IMPALA_THRIFT_CPP_VERSION", "IMPALA_THRIFT_JAVA_VERSION",
                    "IMPALA_THRIFT_PY_VERSION"], deps=["boost", "zlib"]),
  Recipe("tpc-ds", ["IMPALA_TPC_DS_VERSION"]),
  Recipe("tpc-h", ["IMPALA_TPC_H_VERSION"]),
  Recipe("zlib", ["IMPALA_ZLIB_VERSION"]),
  Recipe("zstd", ["IMPALA_ZSTD_VERSION"]),
]

RECIPES = dict((r.name, r) for r in _RECIPES)


def requested_versions(recipe, env):
  """The distinct versions of a package requested by the environment, in order."""
  versions = []
  for var in recipe.version_vars:
    v = env.get(var)
    if v and v not in versions:
      versions.append(v)
  if not versions and recipe.default_version:
    versions.append(recipe.default_version)
  return versions


def dependency_version(recipe, env):
  """The version of a package used when another package depends on it."""
  versions = requested_versions(recipe, env)
  if not versions:
    raise Exception("No version configured for {0}: set {1}".format(
        recipe.name, " or ".join(recipe.version_vars)))
  return versions[0]


# The native toolchain packages bin/bootstrap_toolchain.py installs for an Impala build.
# Kudu is not included: it is only installed together with the cluster components.
DEFAULT_PACKAGES = [
  "llvm", "gcc", "abseil-cpp", "arrow", "avro", "binutils", "boost", "breakpad",
  "bzip2", "calloncehack", "cctz", "cloudflarezlib", "cmake", "crcutil", "croaring",
  "curl", "flatbuffers", "gdb", "gflags", "glog", "gperftools", "jwt-cpp", "libev",
  "libunwind", "lz4", "mold", "openldap", "opentelemetry-cpp", "orc", "protobuf",
  "python", "rapidjson", "re2", "simdutf", "snappy", "tcmalloc", "tpc-h", "tpc-ds",
  "zlib", "zstd", "googletest", "thrift", "hadoop-client",
]
