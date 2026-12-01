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

"""Content-hash cache keys.

The key of a node is the sha256 of a canonical JSON document describing everything
that determines the build output:
 - KEY_SCHEMA, the package name and version
 - the content of the recipe files: the package's scripts, its matching patch
   directory and any in-repo sources (see recipe_files())
 - the content of the shared shell files (functions.sh, env.sh), which define the
   compiler flags
 - the pinned checksums / commits of the package's sources
 - the recipe invocation: script, arguments and deterministic environment
 - the platform: architecture, OS label and libc version
 - the keys of all dependencies (transitively, since dependency keys include theirs)

It deliberately excludes anything that does not affect the output: parallelism,
ccache settings, cache and scratch locations, timestamps and the version of the OS
compiler used for 'system' packages (gcc bootstraps itself; see thirdparty/README.md).
"""

import hashlib
import json
import os

from tp import THIRDPARTY_DIR
from tp import manifest
from tp.cache import sha256_file

# Bump to invalidate every key, e.g. after a change in the driver that affects how
# packages are built or packaged.
KEY_SCHEMA = 1

SHARED_FILES = ["functions.sh", "env.sh"]
SOURCES_SHA256 = "sources.sha256"
SOURCES_GIT = "sources.git"


def _patch_dir_matches(dirname, name, version):
  """Whether '<name>-<v>-patches' applies to 'version'. The patches of a version
  apply to every variant of it, e.g. llvm-22.1.8-patches applies to 22.1.8-pgo."""
  prefix = name + "-"
  suffix = "-patches"
  if not (dirname.startswith(prefix) and dirname.endswith(suffix)):
    return False
  dir_version = dirname[len(prefix):-len(suffix)]
  base = manifest.base_version(version)
  return base == dir_version or base.startswith(dir_version + "-")


def recipe_files(name, version, root=THIRDPARTY_DIR):
  """Files that make up the recipe of 'name' at 'version', relative to 'root'. Those
  are the files copied to the scratch directory for the build. Patch directories for
  other versions are excluded so that they don't affect this version's key."""
  files = [f for f in SHARED_FILES]
  pkg_dir = os.path.join("source", name)
  abs_pkg_dir = os.path.join(root, pkg_dir)
  if not os.path.isdir(abs_pkg_dir):
    raise Exception("No recipe directory {0}".format(abs_pkg_dir))
  for dirpath, dirnames, filenames in os.walk(abs_pkg_dir):
    rel_dir = os.path.relpath(dirpath, root)
    if rel_dir == pkg_dir:
      dirnames[:] = [d for d in dirnames if not d.endswith("-patches")
                     or _patch_dir_matches(d, name, version)]
    dirnames.sort()
    for f in sorted(filenames):
      files.append(os.path.join(rel_dir, f))
  return files


def patch_files(name, version, root=THIRDPARTY_DIR):
  """The patch files that apply to 'name' at 'version'."""
  pkg_dir = os.path.join("source", name) + os.sep
  return [f for f in recipe_files(name, version, root)
          if f.startswith(pkg_dir) and "-patches" + os.sep in f[len(pkg_dir):]]


def read_pins(path):
  """Reads a pin file with '<value>  <pkg>/<name>' lines into a dict."""
  pins = {}
  if not os.path.exists(path):
    return pins
  with open(path) as f:
    for line in f:
      line = line.strip()
      if not line or line.startswith("#"):
        continue
      value, rel = line.split()
      pins[rel] = value
  return pins


def source_pins(recipe, root=THIRDPARTY_DIR):
  """The pinned sources of a recipe: every pin in its pin directories (by default
  '<name>/') plus its extra pins."""
  result = {}
  for pin_file in [SOURCES_SHA256, SOURCES_GIT]:
    pins = read_pins(os.path.join(root, pin_file))
    for rel, value in pins.items():
      if rel.split("/")[0] in recipe.pin_dirs or rel in recipe.extra_pins:
        result[pin_file + ":" + rel] = value
  return result


def invocation(node):
  """The deterministic part of the recipe's environment and command line."""
  recipe = node.recipe
  env = {
    "THIRDPARTY_PACKAGE": recipe.name,
    "THIRDPARTY_COMPILER": recipe.compiler,
    recipe.recipe_var: node.version,
  }
  for d in node.deps:
    env[d.recipe.recipe_var] = d.version
  return {
    "script": recipe.script(node.version),
    "args": recipe.args,
    "env": env,
    "host_env": sorted(recipe.host_env),
  }


def key_document(node, plat, root=THIRDPARTY_DIR):
  """The JSON-serializable document hashed into the key of 'node'. Dependency keys
  must already be computed."""
  files = {}
  for rel in recipe_files(node.name, node.version, root):
    files[rel] = sha256_file(os.path.join(root, rel))
  return {
    "schema": KEY_SCHEMA,
    "name": node.name,
    "version": node.version,
    "files": files,
    "sources": source_pins(node.recipe, root),
    "invocation": invocation(node),
    "platform": plat.to_json(),
    "deps": dict((d.dirname, d.key) for d in node.deps),
  }


def compute_key(node, plat, root=THIRDPARTY_DIR):
  doc = key_document(node, plat, root)
  data = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode("utf-8")
  return hashlib.sha256(data).hexdigest()


def compute_keys(nodes, plat, root=THIRDPARTY_DIR):
  """Computes the keys of 'nodes' (in dependency order) and stores them in node.key."""
  from tp.graph import topological_order
  for n in topological_order(nodes):
    if n.key is None:
      n.key = compute_key(n, plat, root)
  return nodes
