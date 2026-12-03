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

"""Resolves requested packages into a graph of (package, version) nodes."""

import os
import platform as py_platform

from tp import manifest


class Platform(object):
  """The build platform. Part of every cache key."""

  def __init__(self, arch, os_label, libc, os_release):
    self.arch = arch
    # Toolchain OS label, e.g. ec2-package-ubuntu-24-04. Packages built on hosts with
    # the same label are interchangeable.
    self.os_label = os_label
    self.libc = libc
    # <ID><major VERSION_ID>, e.g. ubuntu24.
    self.os_release = os_release

  def to_json(self):
    return {"arch": self.arch, "os_label": self.os_label, "libc": self.libc}


def _read_os_release(path="/etc/os-release"):
  values = {}
  with open(path) as f:
    for line in f:
      if "=" in line:
        k, v = line.rstrip("\n").split("=", 1)
        values[k] = v.strip().strip('"')
  return values


# Maps <ID><major VERSION_ID> from /etc/os-release to the OS label of the supported
# platforms. Hosts with the same label share binary cache artifacts. The labels are the
# ones the prebuilt native-toolchain packages used; they are part of every cache key and
# path, so changing them invalidates the cache. See https://github.com/chef/os_release
# for a database of /etc/os-release files.
OS_LABELS = {
  "rhel8": "ec2-package-rocky-8",
  "centos8": "ec2-package-rocky-8",
  "rocky8": "ec2-package-rocky-8",
  "almalinux8": "ec2-package-rocky-8",
  "rhel9": "ec2-package-rocky-9",
  "rocky9": "ec2-package-rocky-9",
  "almalinux9": "ec2-package-rocky-9",
  "rhel10": "ec2-package-rocky-10",
  "rocky10": "ec2-package-rocky-10",
  "almalinux10": "ec2-package-rocky-10",
  "sles15": "ec2-package-sles-15",
  "sles16": "ec2-package-sles-16",
  "ubuntu20": "ec2-package-ubuntu-20-04",
  "ubuntu22": "ec2-package-ubuntu-22-04",
  "ubuntu24": "ec2-package-ubuntu-24-04",
}


def detect_platform():
  """Detects the platform. For OSes without an entry in OS_LABELS, a label is derived
  from /etc/os-release; the binary cache has no packages for those, so they are built
  locally."""
  os_release = _read_os_release()
  os_id = os_release.get("ID", "unknown").lower()
  major = os_release.get("VERSION_ID", "0").split(".")[0]
  release = "{0}{1}".format(os_id, major)
  label = OS_LABELS.get(release, "{0}-{1}".format(os_id, major))
  try:
    libc = os.confstr("CS_GNU_LIBC_VERSION")
  except (ValueError, OSError):
    libc = "unknown"
  return Platform(py_platform.machine(), label, libc, release)


class Node(object):
  """A package at a specific version. 'deps' are the Nodes it is built against."""

  def __init__(self, recipe, version):
    self.recipe = recipe
    self.version = version
    self.deps = []
    self.runtime_deps = []
    self.key = None

  @property
  def name(self):
    return self.recipe.name

  @property
  def ident(self):
    return (self.name, self.version)

  @property
  def dirname(self):
    """Directory under IMPALA_TOOLCHAIN_PACKAGES_HOME, e.g. boost-1.92.0-p1."""
    return "{0}-{1}".format(self.name, self.version)

  def __repr__(self):
    return self.dirname


class Graph(object):
  def __init__(self, env, plat):
    self.env = env
    self.platform = plat
    self.nodes = {}

  def node(self, name, version=None):
    """Returns the node for package 'name' at 'version' (by default, the version
    configured for dependencies), creating it and its dependencies if needed."""
    if name not in manifest.RECIPES:
      raise Exception("Unknown toolchain package: {0}".format(name))
    recipe = manifest.RECIPES[name]
    if version is None:
      version = manifest.dependency_version(recipe, self.env)
    ident = (name, version)
    if ident in self.nodes:
      node = self.nodes[ident]
      if node.deps is None:
        raise Exception("Dependency cycle involving {0}".format(node))
      return node
    node = Node(recipe, version)
    self.nodes[ident] = node
    deps = node.deps
    node.deps = None  # Marks the node as in progress, for cycle detection.
    for d in recipe.deps():
      deps.append(self.node(d))
    node.deps = deps
    node.runtime_deps = [self.node(d) for d in recipe.runtime_deps()]
    return node

  def requested(self, names):
    """Nodes for every version of each package requested by the environment. Packages
    not supported on this platform are skipped."""
    result = []
    for name in names:
      if name not in manifest.RECIPES:
        raise Exception("Unknown toolchain package: {0}".format(name))
      recipe = manifest.RECIPES[name]
      if not recipe.supported(self.platform.arch, self.platform.os_label):
        continue
      for version in manifest.requested_versions(recipe, self.env):
        n = self.node(name, version)
        if n not in result:
          result.append(n)
    return result


def topological_order(nodes):
  """Returns 'nodes' and their transitive dependencies, dependencies first."""
  order = []
  seen = set()

  def visit(n, path):
    if n.ident in path:
      raise Exception("Dependency cycle: {0}".format(
          " -> ".join(str(p) for p in path + (n.ident,))))
    if n.ident in seen:
      return
    for d in n.deps:
      visit(d, path + (n.ident,))
    seen.add(n.ident)
    order.append(n)

  for n in nodes:
    visit(n, ())
  return order
