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

"""Inline builds of Impala's native toolchain packages with a binary cache.

Modules:
  manifest: the packages, their recipes and their dependencies
  graph:    resolution of requested packages into a dependency graph of Nodes
  keys:     content-hash cache keys for Nodes
  cache:    local and remote binary caches of built packages
  builder:  fetching or building Nodes into IMPALA_TOOLCHAIN_PACKAGES_HOME

This package must remain compatible with Python 3.6 (the system python of RHEL 8) and
must only use the standard library.
"""

import os

# Root of the thirdparty/ directory.
THIRDPARTY_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
