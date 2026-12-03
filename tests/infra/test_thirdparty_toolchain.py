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

# Unit tests for the inline toolchain build driver in thirdparty/tp and its scripts.
# These don't build anything; they check the manifest, the dependency graph, the cache
# keys, the archive validation, the docker invocation and the upload selection.

from __future__ import absolute_import
import importlib.util
import io
import os
import re
import shutil
import sys
import tarfile
import tempfile
import time

import pytest

from tests.common.base_test_suite import BaseTestSuite

THIRDPARTY_DIR = os.path.join(os.environ["IMPALA_HOME"], "thirdparty")
sys.path.insert(0, THIRDPARTY_DIR)

from tp import builder, cache, graph, keys, manifest  # noqa: E402

PLATFORM = graph.Platform("x86_64", "ec2-package-ubuntu-24-04", "glibc 2.39", "ubuntu24")


def load_script(rel_path):
  """Imports a script whose file name is not a valid module name."""
  path = os.path.join(THIRDPARTY_DIR, rel_path)
  name = os.path.basename(path)[:-len(".py")].replace("-", "_")
  spec = importlib.util.spec_from_file_location(name, path)
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module


def make_graph(env=None, plat=PLATFORM):
  return graph.Graph(dict(os.environ) if env is None else env, plat)


def keys_for(env=None, root=THIRDPARTY_DIR, plat=PLATFORM):
  g = make_graph(env, plat)
  g.requested(manifest.DEFAULT_PACKAGES + ["kudu"])
  keys.compute_keys(list(g.nodes.values()), plat, root)
  return dict((n.dirname, n.key) for n in g.nodes.values())


class TestThirdpartyToolchain(BaseTestSuite):

  @pytest.fixture
  def tree(self):
    """A copy of the thirdparty/ recipes and pins that tests can modify."""
    tmp = tempfile.mkdtemp()
    root = os.path.join(tmp, "thirdparty")
    os.makedirs(root)
    for f in keys.SHARED_FILES + [keys.SOURCES_SHA256, keys.SOURCES_GIT]:
      shutil.copy(os.path.join(THIRDPARTY_DIR, f), root)
    shutil.copytree(os.path.join(THIRDPARTY_DIR, "source"), os.path.join(root, "source"))
    yield root
    shutil.rmtree(tmp)

  def test_every_recipe_exists(self):
    for name, recipe in manifest.RECIPES.items():
      recipe_dir = os.path.join(THIRDPARTY_DIR, "source", name)
      assert os.path.isdir(recipe_dir), name
      for version in manifest.requested_versions(recipe, os.environ):
        script = os.path.join(recipe_dir, recipe.script(version))
        assert os.path.isfile(script), (name, version, script)

  def test_every_recipe_dir_is_in_manifest(self):
    for name in os.listdir(os.path.join(THIRDPARTY_DIR, "source")):
      assert name in manifest.RECIPES, name

  def test_default_packages_cover_cmake_deps(self):
    """Every dependency root the CMake build looks for in IMPALA_TOOLCHAIN_PACKAGES_HOME
    (set_dep_root() in the top-level CMakeLists.txt) is an installed package."""
    for name in manifest.DEFAULT_PACKAGES:
      assert name in manifest.RECIPES, name
    with open(os.path.join(os.environ["IMPALA_HOME"], "CMakeLists.txt")) as f:
      cmake = f.read()
    roots = re.findall(r"^set_dep_root(?:_for_target)?\((\w+)", cmake, re.MULTILINE)
    assert len(roots) > 30, roots
    for root in roots:
      name = root.lower().replace("_", "-")
      assert name in manifest.DEFAULT_PACKAGES, root

  def test_toolchain_package_dir(self):
    bin_dir = os.path.join(os.environ["IMPALA_HOME"], "bin")
    sys.path.insert(0, bin_dir)
    try:
      import bootstrap_toolchain
    finally:
      sys.path.remove(bin_dir)
    assert bootstrap_toolchain.toolchain_package_dir("python") == os.path.join(
        os.environ["IMPALA_TOOLCHAIN_PACKAGES_HOME"],
        "python-" + os.environ["IMPALA_PYTHON_VERSION"])

  def test_versions_are_configured(self):
    for name in manifest.DEFAULT_PACKAGES + ["kudu"]:
      recipe = manifest.RECIPES[name]
      if name == "hadoop-client" and not os.environ.get("IMPALA_HADOOP_CLIENT_VERSION"):
        continue  # Only configured on aarch64.
      assert manifest.requested_versions(recipe, os.environ), name

  def test_patch_levels(self):
    """A version with patch level -pN needs at least N patches, unless the recipe
    applies its patches itself."""
    for name, recipe in manifest.RECIPES.items():
      for version in manifest.requested_versions(recipe, os.environ):
        level = manifest.patch_level(version)
        if level:
          patches = keys.patch_files(name, version)
          assert len(patches) >= level, (name, version, patches)

  def test_graph_order_and_implicit_deps(self):
    g = make_graph()
    nodes = g.requested(["orc"])
    order = [n.name for n in graph.topological_order(nodes)]
    assert order.index("binutils") < order.index("gcc") < order.index("cmake")
    assert order.index("protobuf") < order.index("orc")
    assert order.index("abseil-cpp") < order.index("protobuf")
    gcc = g.node("gcc")
    assert [d.name for d in gcc.deps] == ["binutils"]
    assert [d.name for d in g.node("cmake").deps] == ["binutils", "gcc"]
    assert [d.name for d in g.node("snappy").runtime_deps] == ["gcc"]
    assert g.node("binutils").deps == []

  def test_multiple_versions(self):
    env = dict(os.environ)
    env["IMPALA_THRIFT_JAVA_VERSION"] = "0.11.0-p5"
    env["IMPALA_LLVM_ASAN_VERSION"] = env["IMPALA_LLVM_VERSION"]
    g = make_graph(env)
    thrift = [n.version for n in g.requested(["thrift"])]
    assert thrift == [env["IMPALA_THRIFT_CPP_VERSION"], "0.11.0-p5"]
    llvm = [n.version for n in g.requested(["llvm"])]
    assert llvm == [env["IMPALA_LLVM_VERSION"], env["IMPALA_LLVM_DEBUG_VERSION"]]

  def test_platform_filter(self):
    arm = graph.Platform("aarch64", "ec2-package-rocky-9", "glibc 2.34", "rocky9")
    env = dict(os.environ)
    env["IMPALA_HADOOP_CLIENT_VERSION"] = "3.3.6-p3"
    assert make_graph(env).requested(["hadoop-client"]) == []
    assert [n.name for n in make_graph(env, arm).requested(["hadoop-client"])] \
        == ["hadoop-client"]

  def test_cycle_detection(self):
    recipe_a = manifest.Recipe("a-test", default_version="1", deps=["b-test"],
                               compiler=manifest.SYSTEM)
    recipe_b = manifest.Recipe("b-test", default_version="1", deps=["a-test"],
                               compiler=manifest.SYSTEM)
    saved = dict(manifest.RECIPES)
    manifest.RECIPES.update({"a-test": recipe_a, "b-test": recipe_b})
    try:
      with pytest.raises(Exception, match="cycle"):
        make_graph().node("a-test")
    finally:
      manifest.RECIPES.clear()
      manifest.RECIPES.update(saved)

  def test_keys_deterministic(self, tree):
    k1 = keys_for(root=tree)
    k2 = keys_for(root=tree)
    assert k1 == k2
    assert len(set(k1.values())) == len(k1)

  def test_keys_ignore_irrelevant_settings(self, tree):
    base = keys_for(root=tree)
    env = dict(os.environ)
    env["IMPALA_BUILD_THREADS"] = "3"
    env["IMPALA_TOOLCHAIN_PACKAGES_HOME"] = "/elsewhere"
    env["IMPALA_TOOLCHAIN_CACHE_URL"] = "https://example.invalid"
    env["CCACHE_DIR"] = "/tmp/ccache"
    assert keys_for(env, root=tree) == base

  def test_key_changes_with_patch(self, tree):
    base = keys_for(root=tree)
    patch_dir = os.path.join(tree, "source/thrift/thrift-0.24.0-patches")
    patch = os.path.join(patch_dir, sorted(os.listdir(patch_dir))[0])
    with open(patch, "a") as f:
      f.write("\n")
    changed = keys_for(root=tree)
    thrift = "thrift-" + os.environ["IMPALA_THRIFT_CPP_VERSION"]
    assert changed[thrift] != base[thrift]
    # Unrelated packages and the dependencies of thrift are unaffected.
    for unaffected in ["snappy-" + os.environ["IMPALA_SNAPPY_VERSION"],
                       "boost-" + os.environ["IMPALA_BOOST_VERSION"]]:
      assert changed[unaffected] == base[unaffected]

  def test_patch_of_other_version_does_not_change_key(self, tree):
    env = dict(os.environ)
    env["IMPALA_THRIFT_JAVA_VERSION"] = "0.11.0-p5"
    base = keys_for(env, root=tree)
    patch_dir = os.path.join(tree, "source/thrift/thrift-0.11.0-patches")
    with open(os.path.join(patch_dir, sorted(os.listdir(patch_dir))[0]), "a") as f:
      f.write("\n")
    changed = keys_for(env, root=tree)
    assert changed["thrift-0.11.0-p5"] != base["thrift-0.11.0-p5"]
    thrift = "thrift-" + os.environ["IMPALA_THRIFT_CPP_VERSION"]
    assert changed[thrift] == base[thrift]

  def test_dependency_change_cascades(self, tree):
    base = keys_for(root=tree)
    with open(os.path.join(tree, "source/zstd/build.sh"), "a") as f:
      f.write("# changed\n")
    changed = keys_for(root=tree)
    zstd = "zstd-" + os.environ["IMPALA_ZSTD_VERSION"]
    orc = "orc-" + os.environ["IMPALA_ORC_VERSION"]
    snappy = "snappy-" + os.environ["IMPALA_SNAPPY_VERSION"]
    assert changed[zstd] != base[zstd]
    assert changed[orc] != base[orc]
    assert changed[snappy] == base[snappy]

  def test_compiler_change_changes_everything(self, tree):
    base = keys_for(root=tree)
    with open(os.path.join(tree, "env.sh"), "a") as f:
      f.write("# changed\n")
    changed = keys_for(root=tree)
    for k in base:
      assert changed[k] != base[k], k

  def test_source_pin_changes_key(self, tree):
    base = keys_for(root=tree)
    path = os.path.join(tree, keys.SOURCES_SHA256)
    with open(path) as f:
      lines = f.readlines()
    with open(path, "w") as f:
      for line in lines:
        if line.rstrip().endswith("snappy/snappy-1.1.8.tar.gz"):
          line = "0" * 64 + "  snappy/snappy-1.1.8.tar.gz\n"
        f.write(line)
    changed = keys_for(root=tree)
    assert changed["snappy-1.1.8"] != base["snappy-1.1.8"]
    zstd = "zstd-" + os.environ["IMPALA_ZSTD_VERSION"]
    assert changed[zstd] == base[zstd]

  def test_platform_changes_key(self, tree):
    base = keys_for(root=tree)
    other = graph.Platform("x86_64", "ec2-package-rocky-9", "glibc 2.34", "rocky9")
    changed = keys_for(root=tree, plat=other)
    assert all(changed[k] != base[k] for k in base)

  def test_recipe_env_is_scrubbed(self):
    g = make_graph()
    node = g.node("kudu")
    keys.compute_keys([node], PLATFORM)
    host = dict(os.environ)
    host.update({"AWS_ACCESS_KEY_ID": "x", "S3_BUCKET": "b", "CLASSPATH": "c",
                 "JAVA_HOME": "/opt/jdk", "HOME": "/home/u"})
    config = builder.Config("/pkgs", "/cache", "/scratch", "/src")
    env = builder.Builder(config, PLATFORM, env=host).recipe_env(node, "/scratch/kudu")
    for var in ["AWS_ACCESS_KEY_ID", "S3_BUCKET", "CLASSPATH", "IMPALA_HOME"]:
      assert var not in env, var
    assert env["JAVA_HOME"] == "/opt/jdk"
    assert env["PATH"].startswith("/opt/jdk/bin:")
    assert env["BOOST_VERSION"] == os.environ["IMPALA_BOOST_VERSION"]
    assert env["KUDU_VERSION"] == os.environ["IMPALA_KUDU_VERSION"]
    assert env["BUILD_DIR"] == "/pkgs"
    # Packages without host_env don't get JAVA_HOME.
    snappy = g.node("snappy")
    keys.compute_keys([snappy], PLATFORM)
    env = builder.Builder(config, PLATFORM, env=host).recipe_env(snappy, "/s")
    assert "JAVA_HOME" not in env

  def test_artifact_path(self):
    node = make_graph().node("snappy")
    node.key = "ab" * 32
    assert cache.artifact_path(node, PLATFORM) == \
        "v1/x86_64/ec2-package-ubuntu-24-04/snappy/snappy-1.1.8-{0}.tar.gz".format(
            "ab" * 10)

  def _make_archive(self, path, members):
    with tarfile.open(path, "w:gz") as tar:
      for name, kind, target in members:
        info = tarfile.TarInfo(name)
        if kind == "dir":
          info.type = tarfile.DIRTYPE
          tar.addfile(info)
        elif kind == "sym":
          info.type = tarfile.SYMTYPE
          info.linkname = target
          tar.addfile(info)
        else:
          data = b"x"
          info.size = len(data)
          tar.addfile(info, io.BytesIO(data))

  @pytest.mark.parametrize("members,ok", [
    ([("snappy-1.1.8", "dir", None), ("snappy-1.1.8/lib/libsnappy.a", "file", None),
      ("snappy-1.1.8/lib/libstdc++.so.6", "sym",
       "../../gcc-15.3.0/lib64/libstdc++.so.6")], True),
    ([("snappy-1.1.8/../evil", "file", None)], False),
    ([("/etc/evil", "file", None)], False),
    ([("other-1.0/lib/x", "file", None)], False),
    ([("snappy-1.1.8/lib/x", "sym", "/etc/passwd")], False),
    ([("snappy-1.1.8/lib/x", "sym", "../../../etc/passwd")], False),
  ])
  def test_validate_archive(self, members, ok, tmpdir):
    path = str(tmpdir.join("a.tar.gz"))
    self._make_archive(path, members)
    if ok:
      cache.validate_archive(path, "snappy-1.1.8")
    else:
      with pytest.raises(Exception):
        cache.validate_archive(path, "snappy-1.1.8")

  def test_local_cache_and_install_roundtrip(self, tmpdir):
    """Stores an installed package in the local cache, then installs it into an empty
    packages directory from a file:// remote cache."""
    node = make_graph().node("snappy")
    node.key = "cd" * 32
    pkgs = tmpdir.mkdir("pkgs")
    pkg = pkgs.mkdir(node.dirname)
    pkg.mkdir("lib").join("libsnappy.a").write("data")
    config = builder.Config(str(pkgs), str(tmpdir.join("cache")),
                            str(tmpdir.join("scratch")), str(tmpdir.join("src")))
    b = builder.Builder(config, PLATFORM)
    pkg.join(builder.MARKER_FILE).write(b.marker(node) + "\n")
    assert b.is_installed(node)
    b.store(node)
    rel = b.artifact(node)
    assert b.local_cache.get(rel)

    pkgs2 = tmpdir.mkdir("pkgs2")
    config2 = builder.Config(str(pkgs2), str(tmpdir.join("cache2")),
                             str(tmpdir.join("scratch2")), str(tmpdir.join("src2")),
                             cache_url="file://" + str(tmpdir.join("cache")))
    b2 = builder.Builder(config2, PLATFORM)
    assert not b2.is_installed(node)
    path = b2.find_cached(node)
    assert path and os.path.isfile(path)
    b2.install_archive(node, path)
    assert b2.is_installed(node)
    assert pkgs2.join(node.dirname, "lib", "libsnappy.a").read() == "data"

  def test_cached_files_are_world_readable(self, tmpdir):
    """Cached archives (created with mkstemp, mode 0600) and sidecars get mode 0644."""
    local = cache.LocalCache(str(tmpdir.join("cache")))
    fd, src = tempfile.mkstemp(dir=str(tmpdir))
    os.write(fd, b"archive")
    os.close(fd)
    path = local.put_file("v1/x86_64/l/a/a-1-aaaa.tar.gz", src, cache.sha256_file(src))
    for f in [path, path + ".sha256"]:
      assert os.stat(f).st_mode & 0o777 == 0o644, f

  def test_missing_remote_artifact_is_a_miss(self, tmpdir):
    node = make_graph().node("snappy")
    node.key = "ef" * 32
    config = builder.Config(str(tmpdir.join("p")), str(tmpdir.join("c")),
                            str(tmpdir.join("s")), str(tmpdir.join("src")),
                            cache_url="file://" + str(tmpdir.mkdir("empty")))
    assert builder.Builder(config, PLATFORM).find_cached(node) is None

  class FakeBuilder(builder.Builder):
    """A Builder whose builds just create the package directory."""

    def build(self, node):
      pkg = os.path.join(self.config.packages_home, node.dirname)
      os.makedirs(pkg)
      with open(os.path.join(pkg, "lib.a"), "w") as f:
        f.write(node.dirname)
      self.write_metadata(node, 0)
      self.built.append(node)

  def _builder(self, tmpdir, name, remote=None):
    root = tmpdir.join(name)
    config = builder.Config(str(root.join("pkgs")), str(root.join("cache")),
                            str(root.join("scratch")), str(root.join("src")),
                            cache_url=remote)
    return self.FakeBuilder(config, PLATFORM)

  def _publish(self, tmpdir, nodes):
    """Builds 'nodes' with a fake build and returns the file:// URL of a remote cache
    holding their artifacts."""
    producer = self._builder(tmpdir, "producer")
    os.makedirs(producer.config.packages_home)
    for n in nodes:
      producer.build(n)
      producer.store(n)
    return "file://" + producer.config.cache_dir

  @pytest.mark.parametrize("missing", [["protobuf"], ["protobuf", "orc"]])
  def test_builds_only_missing_packages(self, tmpdir, missing):
    """Packages missing from the remote cache are built; everything else, including
    the dependencies of the packages that are built, is fetched."""
    g = make_graph()
    orc = g.requested(["orc"])
    keys.compute_keys(list(g.nodes.values()), PLATFORM)
    closure = graph.topological_order(orc)
    remote = self._publish(tmpdir, [n for n in closure if n.name not in missing])
    b = self._builder(tmpdir, "consumer", remote)
    built, fetched = b.ensure_all(orc)
    if "orc" in missing:
      # orc is built, so all of its dependencies are needed: protobuf is built, the
      # rest is fetched.
      assert sorted(n.name for n in built) == ["orc", "protobuf"]
      assert sorted(n.name for n in fetched) == sorted(
          n.name for n in closure if n.name not in ("orc", "protobuf"))
      for n in closure:
        assert b.is_installed(n), n
    else:
      # orc is fetched, so its build dependencies, including the missing protobuf,
      # are not needed at all. Only its runtime dependency gcc is installed.
      assert built == []
      assert sorted(n.name for n in fetched) == ["gcc", "orc"]
      assert not b.is_installed(g.node("protobuf"))
    # The remote cache was only asked about missing artifacts that are needed.
    assert len(b.remote_misses) == (len(missing) if "orc" in missing else 0)

  def test_installs_from_local_cache_without_remote(self, tmpdir):
    """Packages in the local cache are installed without a remote cache."""
    g = make_graph()
    nodes = graph.topological_order(g.requested(["orc"]))
    keys.compute_keys(list(g.nodes.values()), PLATFORM)
    producer = self._builder(tmpdir, "producer")
    os.makedirs(producer.config.packages_home)
    for n in nodes:
      producer.build(n)
      producer.store(n)
    config = builder.Config(str(tmpdir.join("pkgs")), producer.config.cache_dir,
                            str(tmpdir.join("scratch")), str(tmpdir.join("src")))
    b = self.FakeBuilder(config, PLATFORM)
    built, fetched = b.ensure_all(nodes)
    assert built == []
    assert sorted(n.name for n in fetched) == sorted(n.name for n in nodes)
    for n in nodes:
      assert b.is_installed(n), n

  def test_install_failure_waits_for_pool(self, tmpdir):
    """When one cached package fails to install, the concurrent installs of the others
    finish before the error is raised."""
    g = make_graph()
    nodes = graph.topological_order(g.requested(["orc"]))
    keys.compute_keys(list(g.nodes.values()), PLATFORM)
    failing = nodes[0]

    class FailingBuilder(self.FakeBuilder):
      def install_archive(self, node, path):
        if node is failing:
          raise builder.BuildError("boom")
        time.sleep(0.5)
        super(FailingBuilder, self).install_archive(node, path)

    remote = self._publish(tmpdir, nodes)
    root = tmpdir.join("consumer")
    config = builder.Config(str(root.join("pkgs")), str(root.join("cache")),
                            str(root.join("scratch")), str(root.join("src")),
                            cache_url=remote)
    b = FailingBuilder(config, PLATFORM)
    with pytest.raises(builder.BuildError, match="boom"):
      b.ensure_all(nodes)
    for n in nodes[1:]:
      assert b.is_installed(n), n
    assert not [f for f in os.listdir(config.packages_home)
                if f.startswith(".install-")]

  def test_unreachable_remote_cache(self, tmpdir, monkeypatch):
    """A remote cache that can't be reached is an error that says how to disable it."""
    monkeypatch.setattr(cache.time, "sleep", lambda _: None)
    node = make_graph().node("snappy")
    node.key = "02" * 32
    config = builder.Config(str(tmpdir.join("p")), str(tmpdir.join("c")),
                            str(tmpdir.join("s")), str(tmpdir.join("src")),
                            cache_url="http://127.0.0.1:1/thirdparty-cache")
    with pytest.raises(builder.BuildError, match="IMPALA_TOOLCHAIN_CACHE_URL to empty"):
      builder.Builder(config, PLATFORM).find_cached(node)

  def test_build_disallowed(self, tmpdir):
    node = make_graph().node("snappy")
    node.key = "01" * 32
    config = builder.Config(str(tmpdir.join("p")), str(tmpdir.join("c")),
                            str(tmpdir.join("s")), str(tmpdir.join("src")),
                            allow_build=False)
    with pytest.raises(builder.BuildError, match="IMPALA_TOOLCHAIN_ALLOW_BUILD"):
      builder.Builder(config, PLATFORM).build(node)

  def test_in_docker_command(self):
    in_docker = load_script("docker/in-docker.py")
    host = {"IMPALA_HOME": "/src/impala", "IMPALA_TOOLCHAIN": "/src/impala/toolchain",
            "IMPALA_GCC_VERSION": "15.3.0", "IMPALA_SNAPPY_VERSION": "1.1.8",
            "IMPALA_TOOLCHAIN_CACHE_URL": "https://cache.example",
            "AWS_ACCESS_KEY_ID": "key", "AWS_SECRET_ACCESS_KEY": "secret",
            "JAVA_HOME": "/usr/lib/jvm/host-jdk", "S3_BUCKET": "bucket",
            "IMPALA_TOOLCHAIN_LOCAL_CACHE": "/host/cache", "https_proxy": "http://p:1"}
    dirs = in_docker.host_dirs(host, None, "registry.example/impala-toolchain-x:1")
    assert dirs["/toolchain"] == \
        "/src/impala/toolchain/thirdparty-docker/registry.example_impala-toolchain-x_1"
    assert dirs["/thirdparty-src"] == "/src/impala/toolchain/thirdparty-src"
    cmd = in_docker.docker_command("img", ["--print-keys", "snappy"], host, dirs,
                                   "--memory 8g", uid=1000, gid=1001)
    assert cmd[:3] == ["docker", "run", "--rm"]
    assert "1000:1001" in cmd
    assert "/src/impala:/impala:ro" in cmd
    assert dirs["/toolchain"] + ":/toolchain" in cmd
    assert cmd[-5:] == ["img", "python3", "/impala/thirdparty/build.py", "--print-keys",
                        "snappy"]
    assert cmd[cmd.index("--memory") + 1] == "8g"
    env = dict(cmd[i + 1].split("=", 1) for i, c in enumerate(cmd) if c == "-e")
    for var in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "JAVA_HOME", "S3_BUCKET",
                "IMPALA_TOOLCHAIN_LOCAL_CACHE"]:
      assert var not in env, var
    assert env["IMPALA_SNAPPY_VERSION"] == "1.1.8"
    assert env["IMPALA_TOOLCHAIN_CACHE_URL"] == "https://cache.example"
    assert env["https_proxy"] == "http://p:1"
    assert env["IMPALA_HOME"] == "/impala"
    assert env["IMPALA_TOOLCHAIN"] == "/toolchain"
    assert env["IMPALA_TOOLCHAIN_PACKAGES_HOME"] == \
        "/toolchain/toolchain-packages-gcc15.3.0"
    assert env["IMPALA_TOOLCHAIN_CACHE_UPLOAD"] == "false"

  def test_upload_cache_selects_listed_artifacts(self, tmpdir):
    upload_cache = load_script("upload-cache.py")
    local = cache.LocalCache(str(tmpdir.join("cache")))
    present = ["v1/x86_64/l/a/a-1-aaaa.tar.gz", "v1/x86_64/l/b/b-1-bbbb.tar.gz"]
    for rel in present + ["v1/x86_64/l/stale/stale-1-cccc.tar.gz"]:
      src = str(tmpdir.join("src.tmp"))
      with open(src, "w") as f:
        f.write(rel)
      local.put_file(rel, src, cache.sha256_file(src))

    class FakeUploader(object):
      def __init__(self):
        self.calls = []

      def upload(self, rel, path):
        self.calls.append((rel, path))
        return rel != present[1]  # present[1] already exists remotely

    listing = str(tmpdir.join("list"))
    with open(listing, "w") as f:
      f.write("\n".join(present + [present[0], "", "v1/x86_64/l/c/c-1-dddd.tar.gz"]))
    uploader = FakeUploader()
    uploaded, skipped = upload_cache.upload_listed(
        local, uploader, upload_cache.read_list(listing))
    assert [c[0] for c in uploader.calls] == present
    assert uploaded == [present[0]]
    assert skipped == ["v1/x86_64/l/c/c-1-dddd.tar.gz"]
    with open(listing, "w") as f:
      f.write("../escape.tar.gz\n")
    with pytest.raises(Exception, match="Invalid artifact path"):
      upload_cache.read_list(listing)

  FAKE_AWS = """#!/bin/bash
# Simulates the S3 semantics used by cache.S3Uploader on a local directory.
store="$FAKE_S3_DIR"
while [[ "$1" == --profile ]]; do shift 2; done
op="$2"; shift 2
while [[ $# -gt 0 ]]; do
  case "$1" in
    --bucket) bucket=$2; shift 2;;
    --key) key=$2; shift 2;;
    --body) body=$2; shift 2;;
    --if-none-match) inm=$2; shift 2;;
    *) shift;;
  esac
done
obj="$store/$bucket/$key"
echo "$op $key" >> "$store/calls"
if [[ "$op" == head-object ]]; then
  if [[ -n "$FAKE_S3_NO_READ" ]]; then
    echo "An error occurred (403) AccessDenied" >&2; exit 254
  fi
  [[ -f "$obj" ]] && exit 0
  echo "An error occurred (404) Not Found" >&2; exit 254
fi
if [[ "$op" == put-object ]]; then
  [[ "$inm" == "*" ]] || { echo "unconditional put" >&2; exit 1; }
  if [[ -f "$obj" ]]; then
    echo "An error occurred (PreconditionFailed) when calling the PutObject operation" >&2
    exit 254
  fi
  mkdir -p "$(dirname "$obj")" && cp "$body" "$obj"; exit 0
fi
exit 1
"""

  @pytest.mark.parametrize("can_read", [True, False])
  def test_s3_uploader_never_overwrites(self, tmpdir, monkeypatch, can_read):
    bin_dir = tmpdir.mkdir("bin")
    aws = bin_dir.join("aws")
    aws.write(self.FAKE_AWS)
    aws.chmod(0o755)
    store = tmpdir.mkdir("s3")
    monkeypatch.setenv("PATH", str(bin_dir) + ":" + os.environ["PATH"])
    monkeypatch.setenv("FAKE_S3_DIR", str(store))
    if not can_read:
      # Upload-only credentials: head-object fails with AccessDenied.
      monkeypatch.setenv("FAKE_S3_NO_READ", "1")
    local = cache.LocalCache(str(tmpdir.join("cache")))
    rel = "v1/x86_64/l/a/a-1-aaaa.tar.gz"
    src = str(tmpdir.join("a.tmp"))
    with open(src, "w") as f:
      f.write("first")
    path = local.put_file(rel, src, cache.sha256_file(src))
    uploader = cache.S3Uploader("s3://bucket/prefix", profile="p")
    assert uploader.upload(rel, path)
    published = store.join("bucket", "prefix", *rel.split("/"))
    assert published.read() == "first"
    assert store.join("bucket", "prefix", *(rel + ".sha256").split("/")).check()
    # A different artifact for the same key is never published over the first one.
    with open(path, "w") as f:
      f.write("second")
    assert not uploader.upload(rel, path)
    assert published.read() == "first"
    calls = store.join("calls").read().splitlines()
    assert calls[:3] == ["head-object prefix/" + rel + ".sha256",
                         "put-object prefix/" + rel,
                         "put-object prefix/" + rel + ".sha256"]
    if can_read:
      # With read access, the second upload stops at the existence check.
      assert calls[3:] == ["head-object prefix/" + rel + ".sha256"]
    else:
      assert calls[3:] == ["head-object prefix/" + rel + ".sha256",
                           "put-object prefix/" + rel]

  def test_upload_cache_uploads_to_every_url(self, tmpdir, monkeypatch):
    upload_cache = load_script("upload-cache.py")
    bin_dir = tmpdir.mkdir("bin")
    aws = bin_dir.join("aws")
    aws.write(self.FAKE_AWS)
    aws.chmod(0o755)
    store = tmpdir.mkdir("s3")
    monkeypatch.setenv("PATH", str(bin_dir) + ":" + os.environ["PATH"])
    monkeypatch.setenv("FAKE_S3_DIR", str(store))
    local = cache.LocalCache(str(tmpdir.join("cache")))
    rel = "v1/x86_64/l/a/a-1-aaaa.tar.gz"
    src = str(tmpdir.join("a.tmp"))
    with open(src, "w") as f:
      f.write("new")
    local.put_file(rel, src, cache.sha256_file(src))
    # The artifact already exists in the primary bucket, but not in the mirror.
    primary = store.join("primary", "prefix", *rel.split("/"))
    primary.write("old", ensure=True)
    store.join("primary", "prefix", *(rel + ".sha256").split("/")).write("x")
    listing = tmpdir.join("list")
    listing.write(rel + "\n")
    assert upload_cache.main(["--cache-dir", str(tmpdir.join("cache")),
                              "--list", str(listing),
                              "s3://primary/prefix", "s3://mirror/prefix"]) == 0
    assert primary.read() == "old"
    assert store.join("mirror", "prefix", *rel.split("/")).read() == "new"
