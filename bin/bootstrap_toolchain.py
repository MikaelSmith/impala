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
#
# The purpose of this script is to satisfy the third-party dependencies of Impala:
#  - Native toolchain packages (gcc, llvm, boost, thrift, kudu, ...) are fetched from the
#    binary cache, or built from the recipes in thirdparty/, by the driver in
#    thirdparty/tp. See thirdparty/README.md.
#  - CDP or Apache cluster components (Hadoop, Hive, HBase, Ranger, Ozone, Tez) are
#    downloaded as prebuilt tarballs.
# The script expects bin/impala-config.sh to be sourced to initialize various
# environment variables (including environment variables specifying the versions for
# components). It verifies that bin/impala-config.sh has been sourced by verifying that
# IMPALA_HOME is set. This script will fail if an expected environment variable is not
# present.
#
# To share a toolchain directory between multiple checkouts of Impala (or to use a
# cached copy to avoid downloading a new one), it is best to override IMPALA_TOOLCHAIN
# in bin/impala-config-local.sh or in the environment prior to sourcing
# bin/impala-config.sh. This sets IMPALA_TOOLCHAIN_PACKAGES_HOME as well as
# CDP_COMPONENTS_HOME.
#
# The following environment variables control the behavior of this script:
# IMPALA_TOOLCHAIN_PACKAGES_HOME - Directory in which to place the native toolchain
#   packages.
# SKIP_TOOLCHAIN_BOOTSTRAP - When true, native toolchain packages are not installed.
# IMPALA_TOOLCHAIN_HOST - The host to use for downloading the cluster components
# CDP_COMPONENTS_HOME - Directory to store CDP Hadoop component artifacts
# CDP_BUILD_NUMBER - CDP Hadoop components are built with consistent versions so that
#   Hadoop, Hive, Kudu, etc are all built with versions that are compatible with each
#   other. The way to specify a single consistent set of components is via a build
#   number. This determines the location in s3 to get the artifacts.
# DOWNLOAD_CDH_COMPONENTS - When set to true, this script will also download and extract
#   the CDP Hadoop components (i.e. Hadoop, Hive, HBase, Ranger, Ozone, etc) into
#   CDP_COMPONENTS_HOME as appropriate, and install the Kudu toolchain package.
# IMPALA_<PACKAGE>_VERSION - The version expected for <PACKAGE>. This is typically
#   configured in bin/impala-config.sh and must exist for every package.
# IMPALA_<COMPONENT>_URL - This overrides the download URL for a cluster component. The
#   URL must end with the expected archive name for this component. This is usually used
#   in bin/impala-config-branch.sh or bin/impala-config-local.sh when using custom
#   versions or packages.
#
# The script is directly executable, and it takes no parameters:
#     ./bootstrap_toolchain.py

import logging
import multiprocessing.pool
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time

from string import Template


def wget_and_unpack_package(download_path, file_name, destination, wget_no_clobber):
  if not download_path.endswith("/" + file_name):
    raise Exception("URL {0} does not match with expected file_name {1}"
        .format(download_path, file_name))
  if "closer.cgi" in download_path:
    download_path += "?action=download"
  NUM_ATTEMPTS = 3
  for attempt in range(1, NUM_ATTEMPTS + 1):
    logging.info("Downloading {0} to {1}/{2} (attempt {3})".format(
      download_path, destination, file_name, attempt))
    # --no-clobber avoids downloading the file if a file with the name already exists
    try:
      cmd = ["wget", "-q", download_path,
             "--output-document={0}/{1}".format(destination, file_name)]
      if wget_no_clobber:
        cmd.append("--no-clobber")
      subprocess.check_call(cmd)
      break
    except subprocess.CalledProcessError as e:
      if attempt == NUM_ATTEMPTS:
        raise
      logging.error("Download failed; retrying after sleep: " + str(e))
      time.sleep(10 + random.random() * 5)  # Sleep between 10 and 15 seconds.
  logging.info("Extracting {0}".format(file_name))
  subprocess.check_call(["tar", "xzf", os.path.join(destination, file_name),
                         "--directory={0}".format(destination)])
  os.unlink(os.path.join(destination, file_name))


class DownloadUnpackTarball(object):
  """
  The basic unit of work for bootstrapping the toolchain is:
   - check if a package is already present (via the needs_download() method)
   - if it is not, download a tarball and unpack it into the appropriate directory
     (via the download() method)
  In this base case, everything is known: the url to download from, the archive to
  unpack, and the destination directory.
  """
  def __init__(self, url, archive_name, destination_basedir, directory_name, makedir):
    self.url = url
    self.archive_name = archive_name
    assert self.archive_name.endswith(".tar.gz")
    self.archive_basename = self.archive_name.replace(".tar.gz", "")
    self.destination_basedir = destination_basedir
    # destination base directory must exist
    assert os.path.isdir(self.destination_basedir)
    self.directory_name = directory_name
    self.makedir = makedir

  def pkg_directory(self):
    return os.path.join(self.destination_basedir, self.directory_name)

  def needs_download(self):
    if os.path.isdir(self.pkg_directory()): return False
    return True

  def download(self):
    unpack_dir = self.pkg_directory()
    if self.makedir:
      # Download and unpack in a temp directory, which we'll later move into place
      download_dir = tempfile.mkdtemp(dir=self.destination_basedir)
    else:
      download_dir = self.destination_basedir
    try:
      wget_and_unpack_package(self.url, self.archive_name, download_dir, False)
    except:  # noqa
      # Clean up any partially-unpacked result.
      if os.path.isdir(unpack_dir):
        shutil.rmtree(unpack_dir)
      # Only delete the download directory if it is a temporary directory
      if download_dir != self.destination_basedir and os.path.isdir(download_dir):
        shutil.rmtree(download_dir)
      raise
    if self.makedir:
      os.rename(download_dir, unpack_dir)


class TemplatedDownloadUnpackTarball(DownloadUnpackTarball):
  def __init__(self, url_tmpl, archive_name_tmpl, destination_basedir_tmpl,
               directory_name_tmpl, makedir, template_subs):
    url = self.__do_substitution(url_tmpl, template_subs)
    archive_name = self.__do_substitution(archive_name_tmpl, template_subs)
    destination_basedir = self.__do_substitution(destination_basedir_tmpl, template_subs)
    directory_name = self.__do_substitution(directory_name_tmpl, template_subs)
    super(TemplatedDownloadUnpackTarball, self).__init__(url, archive_name,
        destination_basedir, directory_name, makedir)

  def __do_substitution(self, template, template_subs):
    return Template(template).substitute(**template_subs)


class EnvVersionedPackage(TemplatedDownloadUnpackTarball):
  def __init__(self, name, url_prefix_tmpl, destination_basedir, explicit_version=None,
               archive_basename_tmpl=None, unpack_directory_tmpl=None, makedir=False,
               template_subs_in={}, target_comp=None):
    template_subs = template_subs_in
    template_subs["name"] = name
    template_subs["version"] = self.__compute_version(name, explicit_version,
        target_comp)
    # The common case is that X.tar.gz unpacks to X directory. archive_basename_tmpl
    # allows overriding the value of X (which defaults to ${name}-${version}).
    # If X.tar.gz unpacks to Y directory, then unpack_directory_tmpl allows overriding Y.
    if archive_basename_tmpl is None:
      archive_basename_tmpl = "${name}-${version}"
    archive_name_tmpl = archive_basename_tmpl + ".tar.gz"
    if unpack_directory_tmpl is None:
      unpack_directory_tmpl = archive_basename_tmpl
    url_tmpl = self.__compute_url(name, archive_name_tmpl, url_prefix_tmpl, target_comp)
    super(EnvVersionedPackage, self).__init__(url_tmpl, archive_name_tmpl,
        destination_basedir, unpack_directory_tmpl, makedir, template_subs)

  def __compute_version(self, name, explicit_version, target_comp=None):
    if explicit_version is not None:
      return explicit_version
    else:
      # When getting the version from the environment, we need to standardize the name
      # to match expected environment variables.
      std_env_name = name.replace("-", "_").upper()
      if target_comp:
        std_env_name += '_' + target_comp.upper()
      version_env_var = "IMPALA_{0}_VERSION".format(std_env_name)
      env_version = os.environ.get(version_env_var)
      if not env_version:
        raise Exception("Could not find version for {0} in environment var {1}".format(
          name, version_env_var))
      return env_version

  def __compute_url(self, name, archive_name_tmpl, url_prefix_tmpl, target_comp=None):
    # The URL defined in the environment (IMPALA_*_URL) takes precedence. If that is
    # not defined, use the standard URL (url_prefix + archive_name)
    std_env_name = name.replace("-", "_").upper()
    if target_comp:
      std_env_name += '_' + target_comp.upper()
    url_env_var = "IMPALA_{0}_URL".format(std_env_name)
    url_tmpl = os.environ.get(url_env_var)
    if not url_tmpl:
      url_tmpl = os.path.join(url_prefix_tmpl, archive_name_tmpl)
    return url_tmpl


class CdpComponent(EnvVersionedPackage):
  def __init__(self, name, explicit_version=None, archive_basename_tmpl=None,
               unpack_directory_tmpl=None, makedir=False):
    # Compute the CDP base URL (based on the IMPALA_TOOLCHAIN_HOST and CDP_BUILD_NUMBER)
    if "IMPALA_TOOLCHAIN_HOST" not in os.environ or "CDP_BUILD_NUMBER" not in os.environ:
      logging.error("Impala environment not set up correctly, make sure "
                    "impala-config.sh is sourced.")
      sys.exit(1)
    template_subs = {"toolchain_host": os.environ["IMPALA_TOOLCHAIN_HOST"],
                     "cdp_build_number": os.environ["CDP_BUILD_NUMBER"]}
    url_prefix_tmpl = "https://${toolchain_host}/build/cdp_components/" + \
        "${cdp_build_number}/tarballs/"

    # Get the output base directory from CDP_COMPONENTS_HOME
    destination_basedir = os.environ["CDP_COMPONENTS_HOME"]
    super(CdpComponent, self).__init__(name, url_prefix_tmpl, destination_basedir,
                                       explicit_version=explicit_version,
                                       archive_basename_tmpl=archive_basename_tmpl,
                                       unpack_directory_tmpl=unpack_directory_tmpl,
                                       makedir=makedir, template_subs_in=template_subs)


class ApacheComponent(EnvVersionedPackage):
  def __init__(self, name, explicit_version=None, archive_basename_tmpl=None,
               unpack_directory_tmpl=None, makedir=False, component_path_tmpl=None):
    # Compute the apache base URL (based on the APACHE_MIRROR)
    if "APACHE_COMPONENTS_HOME" not in os.environ:
      logging.error("Impala environment not set up correctly, make sure "
                    "impala-config.sh is sourced.")
      sys.exit(1)
    template_subs = {"apache_mirror": os.environ["APACHE_MIRROR"]}
    # Different components have different sub-paths. For example, hive is hive/hive-xxx,
    # hadoop is hadoop/common/hadoop-xxx. The default is hive format.
    if component_path_tmpl is None:
      component_path_tmpl = "${name}/${name}-${version}/"
    url_prefix_tmpl = "${apache_mirror}/" + component_path_tmpl

    # Get the output base directory from APACHE_COMPONENTS_HOME
    destination_basedir = os.environ["APACHE_COMPONENTS_HOME"]
    super(ApacheComponent, self).__init__(name, url_prefix_tmpl, destination_basedir,
                                       explicit_version=explicit_version,
                                       archive_basename_tmpl=archive_basename_tmpl,
                                       unpack_directory_tmpl=unpack_directory_tmpl,
                                       makedir=makedir, template_subs_in=template_subs)


def execute_many(f, args):
  """
  Executes f(a) for a in args using a threadpool to execute in parallel.
  The pool uses the smaller of 4 and the number of CPUs in the system
  as the pool size.
  """
  pool = multiprocessing.pool.ThreadPool(processes=min(multiprocessing.cpu_count(), 4))
  return pool.map(f, args, 1)


def create_directory_from_env_var(env_var):
  dir_name = os.environ.get(env_var)
  if not dir_name:
    logging.error("Impala environment not set up correctly, make sure "
        "{0} is set.".format(env_var))
    sys.exit(1)
  if not os.path.exists(dir_name):
    os.makedirs(dir_name)


def get_hadoop_downloads():
  cluster_components = []
  use_apache_hadoop = os.environ["USE_APACHE_HADOOP"] == "true"
  use_apache_hbase = os.environ["USE_APACHE_HBASE"] == "true"
  use_apache_hive = (os.environ["USE_APACHE_HIVE_3"] == "true"
                     or os.environ["USE_APACHE_HIVE_2"] == "true")
  use_apache_tez = os.environ["USE_APACHE_TEZ"] == "true"
  use_apache_ranger = os.environ["USE_APACHE_RANGER"] == "true"
  use_apache_ozone = os.environ["USE_APACHE_OZONE"] == "true"
  if use_apache_hadoop:
    hadoop = ApacheComponent("hadoop",
                             component_path_tmpl="${name}/common/${name}-${version}/",
                             archive_basename_tmpl="${name}-${version}")
  else:
    hadoop = CdpComponent("hadoop")

  if use_apache_hbase:
    hbase = ApacheComponent("hbase",
                            component_path_tmpl="${name}/${version}/",
                            archive_basename_tmpl="${name}-${version}-hadoop3-bin",
                            unpack_directory_tmpl="${name}-${version}-hadoop3")
  else:
    hbase = CdpComponent("hbase",
                         archive_basename_tmpl="hbase-${version}-bin",
                         unpack_directory_tmpl="hbase-${version}")

  if use_apache_hive:
    hive = ApacheComponent("hive", archive_basename_tmpl="apache-hive-${version}-bin")
    hive_src = ApacheComponent("hive", archive_basename_tmpl="apache-hive-${version}-src")
  else:
    hive = CdpComponent("hive", archive_basename_tmpl="apache-hive-${version}-bin")
    hive_src = CdpComponent("hive-source",
                            explicit_version=os.environ.get("IMPALA_HIVE_VERSION"),
                            archive_basename_tmpl="hive-${version}-source",
                            unpack_directory_tmpl="hive-${version}")
  if use_apache_tez:
    tez = ApacheComponent("tez",
                          component_path_tmpl="${name}/${version}/",
                          archive_basename_tmpl="apache-${name}-${version}-bin")
  else:
    tez = CdpComponent("tez",
                       archive_basename_tmpl="tez-${version}-minimal",
                       makedir=True)
  if use_apache_ranger:
    url_prefix_tmpl = "https://${toolchain_host}/build/apache_components/tarballs/" + \
        "${name}/${version}/"
    archive_basename_tmpl = "${name}-${version}-admin"
    template_subs = {
      "toolchain_host": os.environ["IMPALA_TOOLCHAIN_HOST"],
    }
    destination_basedir = os.environ["APACHE_COMPONENTS_HOME"]
    ranger = EnvVersionedPackage("ranger",
                                 url_prefix_tmpl,
                                 destination_basedir,
                                 archive_basename_tmpl=archive_basename_tmpl,
                                 template_subs_in=template_subs)
  else:
    ranger = CdpComponent("ranger", archive_basename_tmpl="ranger-${version}-admin")

  if use_apache_ozone:
    ozone = ApacheComponent("ozone", component_path_tmpl="ozone/${version}")
  else:
    ozone = CdpComponent("ozone")

  use_override_hive = \
      "HIVE_VERSION_OVERRIDE" in os.environ and os.environ["HIVE_VERSION_OVERRIDE"] != ""
  use_override_ranger = \
      "RANGER_VERSION_OVERRIDE" in os.environ and \
      os.environ["RANGER_VERSION_OVERRIDE"] != ""
  # If we are using a locally built Hive we do not have a need to pull hive as a
  # dependency. The same applies to Ranger.
  cluster_components.extend([hadoop, hbase, ozone])
  if not use_override_hive:
    cluster_components.extend([hive, hive_src])
  if not use_override_ranger:
    cluster_components.extend([ranger])
  cluster_components.extend([tez])
  return cluster_components


def add_thirdparty_to_path():
  """Makes the toolchain build driver (thirdparty/tp) importable."""
  thirdparty_dir = os.path.join(os.environ["IMPALA_HOME"], "thirdparty")
  if thirdparty_dir not in sys.path:
    sys.path.insert(0, thirdparty_dir)


def ensure_toolchain_packages(names):
  """Fetches the native toolchain packages 'names' (at every version configured in the
  environment) from the binary cache, or builds them from source. See
  thirdparty/README.md."""
  add_thirdparty_to_path()
  from tp import builder
  builder.ensure_packages(names)


def toolchain_package_dir(name):
  """The directory of native toolchain package 'name' at its configured version."""
  add_thirdparty_to_path()
  from tp import manifest
  version = manifest.dependency_version(manifest.RECIPES[name], os.environ)
  return os.path.join(os.environ["IMPALA_TOOLCHAIN_PACKAGES_HOME"],
                      "{0}-{1}".format(name, version))


def ensure_toolchain_package(name):
  """Makes sure native toolchain package 'name' is installed at its configured version
  and returns its directory."""
  ensure_toolchain_packages([name])
  return toolchain_package_dir(name)


def main():
  """
  Validates that bin/impala-config.sh has been sourced by verifying that $IMPALA_HOME
  and $IMPALA_TOOLCHAIN_PACKAGES_HOME are in the environment. We assume that if these
  are set, then IMPALA_<PACKAGE>_VERSION environment variables are also set. This will
  create the directory specified by $IMPALA_TOOLCHAIN_PACKAGES_HOME if it does not
  already exist. There are two main categories of packages:
   - Native toolchain packages (thirdparty/tp/manifest.py) are fetched from the binary
     cache, or built from source, unless $SKIP_TOOLCHAIN_BOOTSTRAP is true. Kudu is
     only installed together with the cluster components.
   - Hadoop component packages are the CDP builds of Hadoop components such as Hadoop,
     Hive, HBase, etc. Hadoop component packages are organized as a consistent set of
     compatible version via a build number (i.e. CDP_BUILD_NUMBER). Hadoop component
     packages are only downloaded if $DOWNLOAD_CDH_COMPONENTS is true. The versions used
     for Hadoop components come from the CDP versions based on the $CDP_BUILD_NUMBER.
     CDP Hadoop packages are downloaded into $CDP_COMPONENTS_HOME.
  """
  logging.basicConfig(level=logging.INFO,
      format='%(asctime)s %(threadName)s %(levelname)s: %(message)s')
  # 'sh' module logs at every execution, which is too noisy
  logging.getLogger("sh").setLevel(logging.WARNING)

  if not os.environ.get("IMPALA_HOME"):
    logging.error("Impala environment not set up correctly, make sure "
          "impala-config.sh is sourced.")
    sys.exit(1)

  # Create the toolchain directory if necessary
  create_directory_from_env_var("IMPALA_TOOLCHAIN_PACKAGES_HOME")

  downloads = []
  native_packages = []
  bootstrap_native = os.getenv("SKIP_TOOLCHAIN_BOOTSTRAP", "false") != "true"
  if bootstrap_native:
    add_thirdparty_to_path()
    from tp import manifest
    native_packages += manifest.DEFAULT_PACKAGES
  if os.getenv("DOWNLOAD_CDH_COMPONENTS", "false") == "true":
    create_directory_from_env_var("CDP_COMPONENTS_HOME")
  if os.getenv("DOWNLOAD_APACHE_COMPONENTS", "false") == "true":
    create_directory_from_env_var("APACHE_COMPONENTS_HOME")
  if (os.getenv("DOWNLOAD_CDH_COMPONENTS", "false") == "true"
      or os.getenv("DOWNLOAD_APACHE_COMPONENTS", "false") == "true"):
    if bootstrap_native:
      # The minicluster runs Kudu from the native toolchain.
      native_packages.append("kudu")
    downloads += get_hadoop_downloads()

  components_needing_download = [d for d in downloads if d.needs_download()]

  def download(component):
    component.download()

  execute_many(download, components_needing_download)

  if native_packages:
    ensure_toolchain_packages(native_packages)


if __name__ == "__main__": main()
