# Toolchain builder images

These images define clean build environments for the native toolchain packages (see
`../README.md`). They are used to build the packages that are published to the binary
cache, so that the result doesn't depend on which development packages happen to be
installed on a particular host. Regular inline builds as part of an Impala build don't
use them.

There is one image per supported OS label, defined by `<distro>.df`. The images are
imported from the native-toolchain project.

## Building the images

    thirdparty/docker/build-images.py                          # all images, in parallel
    thirdparty/docker/build-images.py --docker_file redhat9.df # a single image

The images are tagged `impala-toolchain-<distro>`, and each image's build log is written
to `impala-toolchain-<distro>.log` in the current directory. Image builds run
`all/postinstall.sh` (awscli, maven and ccache) and then `all/assert-dependencies-present.py`.

The SLES images are based on `registry.suse.com` images and need access to the SLES
repositories.

## Pushing and multi-platform images

`--registry=example-registry.com/namespace` pushes the images to a registry.

`--multi` builds amd64 and arm64 images under one tag and requires `--registry`. It
needs QEMU and a
[docker-container](https://docs.docker.com/engine/reference/commandline/buildx_create/#docker-container-driver)
builder:

    apt install binfmt-support qemu-user-static qemu-system-x86
    docker buildx create --use

## Building packages in an image

`in-docker.py` runs `thirdparty/build.py` in an image, with the package versions of the
current environment (source `bin/impala-config.sh` first):

    thirdparty/docker/in-docker.py impala-toolchain-redhat9 snappy
    thirdparty/docker/in-docker.py impala-toolchain-redhat9 --print-keys

The build runs as the current user. Packages, the local binary cache, scratch directories
and logs go to `$IMPALA_TOOLCHAIN/thirdparty-docker/<image>` on the host (override with
`--work-dir`). In the container that directory is always `/toolchain`. The source cache
and ccache are shared with builds outside containers.

No credentials are passed into the container. `bin/jenkins/populate-toolchain-cache.sh`
with `TOOLCHAIN_DOCKER_IMAGE` set builds everything in an image and then uploads the
results from the host.

A host can only run images of its own architecture at a useful speed, so arm64
packages need an arm64 host.
