# Native library cross-compilation toolchain

Every native library under `libs/` (libvec in `libs/simdvec`, libsimdjson in `libs/simdjson`, ...) is
built with the toolchain in this directory. Each library keeps its own build (a `Makefile`, a script, ...)
in `libs/<library>/native/`, and declares how Gradle builds and publishes it in `libs/<library>/build.gradle`.

The compiled targets — `darwin-aarch64`, `linux-aarch64`, `linux-x64`, `windows-x64` — are all
cross-compiled inside a single toolchain image. Windows uses llvm-mingw (clang, mingw-w64 and UCRT),
installed into the image from its pinned release. A library may also stage pinned, checksummed upstream
binaries for some platforms instead of compiling them, as `libs/zstd` does for Darwin (including
`darwin-x64`) and Windows.

For the Linux targets everything comes from Debian packages: clang plus the
`libstdc++-*-dev-{arm64,amd64}-cross` sysroots, installed straight into the image. Darwin has no
equivalent package, so its sysroot is assembled during the image build from Apple's open-source
distributions (Libc, xnu, Libm, libpthread, libplatform, libmalloc) plus upstream libc++ headers.
That assembly is why most of this document is about Darwin; the Linux targets need nothing beyond
the `--target=` flag.

This document explains the workflow for building a library for all its targets.
Details and the reasoning behind each piece is in the comments of the files themselves.
Paths such as `./build_cross_toolchain_image.sh` are relative to this directory; Gradle commands
run from the repository root.

| File | Role                                                                                                        |
|---|-------------------------------------------------------------------------------------------------------------|
| `Dockerfile.cross-toolchain` | Defines the docker image: clang, the Linux cross sysroots, and the Darwin sysroot at `/opt/darwin-sysroot`. |
| `build_cross_toolchain_image.sh` | Builds and pushes the image. Holds the image `VERSION`.                                                     |
| `darwin-sysroot/versions.env` | Pinned Apple component tags and libc++ version.                                                             |
| `darwin-sysroot/assemble.sh` | Assembles the Darwin sysroot. Runs during the image build only.                                             |
| `darwin-sysroot/probe.cpp` | Declares which system headers the sysroot must support.                                                     |
| `libs/<library>/native/` | The sources of one library, and the build (`Makefile`, script, ...) that compiles and links them. |
| `libs/<library>/build.gradle` | The `nativeLibraryBuild {}` block: hashed sources, toolchain image, build commands, and where the binaries and debug info are collected from. |

`probe.cpp` is the one to know about: `assemble.sh` compiles it to decide which xnu headers to
keep, so the sysroot contains exactly the system headers reachable from the includes listed
there.

## Where the code goes

| Location | What lives there |
|---|---|
| `libs/<library>/` | One self-contained project: Java bindings, `native/` (build scripts and sources), `build.gradle`. For example: `libs/simdvec`, `libs/simdjson`, `libs/zstd` |
| `libs/native-toolchain/` | The shared cross-compilation toolchain (this directory) |
| `libs/foreign-library/` | The Java binding framework: annotations, the annotation processor (`processor/`), and test support (`testing/`) |
| `libs/foreign-adapter/` | JDK 21 vs 22+ shims for the FFM API, used by generated code |
| `libs/native/` | Only platform bindings (libc, kernel32); new libraries do not go here |

This document covers the native side: building, toolchain and publishing. How to write the Java
bindings, and how to test and benchmark them, is in [`libs/foreign-library/README.md`](../foreign-library/README.md).

## Build and test a library

Gradle uses the artifact published for the hash of a library's sources, and builds the library only
when none exists, so a change to the native sources is what triggers a build. Each library has an
environment variable (`VEC_NATIVE_BUILD` for libvec, `SIMDJSON_NATIVE_BUILD` for libsimdjson, ...)
that selects how that build runs; tests then run against what was just built. The examples below
use libvec.

Fast iteration, using the host compiler and (on a Mac) the Xcode SDK, for the host platform only:

```sh
VEC_NATIVE_BUILD=host ./gradlew --no-daemon :libs:simdvec:test
```

The real cross build of all four targets, using the toolchain image and the assembled sysroot.
This is what CI builds and publishes:

```sh
VEC_NATIVE_BUILD=docker ./gradlew --no-daemon :libs:simdvec:test
```

To try a toolchain image you built locally, point the build at it with `NATIVE_TOOLCHAIN_IMAGE`:

```sh
libs/native-toolchain/build_cross_toolchain_image.sh --local  # tags es-native-cross-toolchain:local
rm -rf libs/simdvec/native/build                              # the build does not see an image change
NATIVE_TOOLCHAIN_IMAGE=es-native-cross-toolchain:local VEC_NATIVE_BUILD=docker \
  ./gradlew --no-daemon :libs:simdvec:test
```

How each library builds, and the environment variables its build reads (such as a compiler
override), is documented in the library's README.

`--no-daemon` avoids a reused Gradle daemon whose environment cannot start `docker` ("A problem
occurred starting process 'command 'docker''").

Neither command publishes anything without a credential; see *Publish a library* for how CI
publishes, and how to publish from your own machine.

Useful checks on a Darwin build (libvec, from `libs/simdvec/native`):

```sh
# imports; must all exist on the target OS, as the Darwin link resolves them at load time
nm -u build/libs/vec/shared/aarch64/libvec.dylib

# deployment target; minos must match the --target= in the Makefile
otool -l build/libs/vec/shared/aarch64/libvec.dylib | grep -A3 LC_BUILD_VERSION

# what the sysroot was built from: component tags, licences, header counts
docker run --rm es-native-cross-toolchain:local cat /opt/darwin-sysroot/MANIFEST
```

## Add a system header

When a library starts including a system header that no other library uses, the new `#include`
will result in a compilation error, as the toolchain fails to resolve it.
To fix it, you will need to add the missing system header(s) to the Darwin sysroot:

1. Add the include to `darwin-sysroot/probe.cpp`, in the matching group.
2. Rebuild and verify: `./build_cross_toolchain_image.sh --local`. `assemble.sh` fails the build
   if the header is missing from the sysroot or carries no open-source licence. Then build the
   library against it with `NATIVE_TOOLCHAIN_IMAGE=es-native-cross-toolchain:local` (see
   *Build and test a library*).
3. Bump `VERSION` in `build_cross_toolchain_image.sh`, then
   `./build_cross_toolchain_image.sh` to push it. Pushing needs `docker.elastic.co` rights; the
   script's comments explain how to log in.
4. Point the library that needs the header at the new tag (its `toolchainImage`). Moving the other
   libraries to it (`git grep es-native-cross-toolchain:` finds them all) is optional: the image is
   part of each library's hash, so moving one makes CI rebuild and republish it.

Steps 3 and 4 are needed because the sysroot is baked into the image. CI pulls the image by tag, so
the new image must be pushed before the PR that uses it can build in CI; keep the `probe.cpp` change
and the `toolchainImage` change in the same PR, so reviewers see what the new tag contains.

The Linux targets take their headers from the Debian `*-cross` packages installed in
`Dockerfile.cross-toolchain`: a missing Linux header means a missing package there. Add it, then follow
with the same rebuild, bump and push sequence.

## Add a native library

1. Create `libs/<library>/native/` with the sources and build files. The Gradle plugin is agnostic
   wrt the build: it runs a docker command, which must build every supported platform
   inside the image into the paths `collect` maps, and a host command, which receives an output
   directory and must put the current platform's library in `<output dir>/<os>-<arch>/`. You can look
   at the existing libraries as examples: `libs/simdvec` and `libs/simdjson` build with a `Makefile`,
   `libs/zstd` with a shell script. Whatever the mechanism, the build must:
   - keep debug info separate from the stripped binaries (`.dSYM`, `.so.debug`, `.pdb`);
   - export the functions the Java bindings call with C linkage and default visibility (see e.g. the
     `EXPORT` macro in `libs/simdvec/native/src/vec/headers/vec.h`).

   Linux binaries must load on the oldest supported distribution, RHEL 8 (glibc 2.28,
   GLIBCXX 3.4.25). For C++, the image ships GCC 8 libstdc++ cross headers;
   `libs/simdjson/native/Makefile` shows how to build against them, and its `verify-linux-abi` target
   how to check the result.
2. Copy the Darwin flags verbatim. The `-isystem` order must be kept as is for the C pre-processor to resolve headers correctly:

   ```make
   MACOS_SYSROOT ?= /opt/darwin-sysroot
   CLANG_RESOURCE = $(shell $(CLANG_CXX) -print-resource-dir)
   CLANG      = $(CLANG_CXX) --target=arm64-apple-macos14 -nostdinc \
                  -isystem $(MACOS_SYSROOT)/usr/include/c++/v1 \
                  -isystem $(CLANG_RESOURCE)/include \
                  -isystem $(MACOS_SYSROOT)/usr/include
   CLANG_LINK = $(CLANG_CXX) --target=arm64-apple-macos14 -fuse-ld=lld -nostdlib \
                  -Wl,-undefined,dynamic_lookup
   ```

3. Wire the build into Gradle: apply `elasticsearch.native-library-build` in
   `libs/<library>/build.gradle` and declare a `nativeLibraryBuild {}` block, modelled on
   `libs/simdvec/build.gradle`:
   - `modeEnvironmentVariable`, conventionally named `<LIBRARY>_NATIVE_BUILD` (modes are described in
     *Publish a library*);
   - `workingDir`, where the build runs, normally `native/`;
   - `sources`, relative to the project directory, covering every file that determines the binaries
     (sources, headers, `Makefile`, scripts). Third-party inputs can be pinned by URL and SHA-256 in a
     hashed file (see e.g. `libs/zstd/native/zstd-inputs.sh`);
   - `toolchainImage`: the newest tag in use (`git grep es-native-cross-toolchain:`), pinned by
     digest (`:<N>@sha256:<digest>`);
   - `forwardedEnvironment`, the environment variables the build reads (e.g. simdvec and simdjson forward
     `CLANG_CXX`). In `docker` mode, only listed variables reach the build, and those that are set are part of the hash
     (see *Publish a library*);
   - `supportedPlatforms`, in step with the `unavailableOn` of the Java bindings;
   - the repository variables (`artifactRepositoryUrl`, `artifactName`, `publishCredentialEnvironmentVariable`),
     the same as the existing libraries;
   - `dockerCommand` and `hostCommand`;
   - where each platform's output is collected from (`collect`), and its debug info (`debugInfoCollect`).
     Library file names must be what `System.mapLibraryName` produces (`libfoo.so`, `libfoo.dylib`,
     `foo.dll`), because that is how the runtime loader looks for them.
4. Build it with `<LIBRARY>_NATIVE_BUILD=docker`. If a system header is missing, follow
   *Add a system header* above.
5. Have CI build it: in `.buildkite/hooks/pre-command`, default `<LIBRARY>_NATIVE_BUILD` to `docker`
   next to the existing libraries, and add it to the condition that logs in to `docker.elastic.co`.
   Without this, CI jobs look for a published artifact, and fail when the hash is new.

Applying the plugin does two things:
- when a test or benchmark task in a project that depends on this project forks a JVM, the task adds the directory containing the library to the list of directories the JVM uses to load native libraries (`es.nativelibs.path`);
- every project that applies `elasticsearch.native-library-collection` gets the library: for example, the `:distribution:archives` and `:distribution:packages` projects, which copy it into `lib/platform` in every archive and package they build.

There is no version to declare either: every build resolves the library by the hash of its sources.

When the library ships in the distribution, add at least one test for it to
`qa/packaging/src/test/java/org/elasticsearch/packaging/test/NativeLibraryTests.java`, so it is
exercised through Elasticsearch on the packaging distro matrix (old glibc included); see the zstd and
simdvec tests there. If its Java module lands in the distribution's
`lib/`, add the module to `EXPECTED_ES_SERVER_MODULES` in `InternalDistributionModuleCheckTaskProvider`.

## Bump the sysroot components

Do not bump the Apple component tags individually: they share
types and macros across headers, so they only work as the set Apple shipped together.
If you need to bump them, you can find that set in the `apple-oss-distributions/distribution-macOS`
repository, which tracks every component as a git submodule and has one branch per
macOS release (`rel/macOS-15`, `rel/macOS-26`, ...).
The submodule commits on a branch are the coherent set.
It is possible to map each to its tag with:

```sh
gh api repos/apple-oss-distributions/distribution-macOS/git/trees/rel/macOS-15 \
  --jq '.tree[] | select(.type=="commit") | "\(.path) \(.sha)"'
gh api repos/apple-oss-distributions/<component>/tags --jq '.[] | select(.commit.sha=="<sha>") | .name'
```

NOTE: Libm is not in that manifest. It has its own tag, but it is unlikely you need to worry about it, as
it has not changed since 2002.

1. Edit `darwin-sysroot/versions.env`.
2. `./build_cross_toolchain_image.sh --local`. The licence scan and the `probe.cpp` compile both
   run here, so a component that drops a header or changes licensing fails the build.
3. Diff `/opt/darwin-sysroot/xnu-closure.txt` against the previous image to see which headers
   entered or left.
4. Bump the image `VERSION` and push, as in *Add a system header*.

Raising the deployment target above `arm64-apple-macos14` also means raising `LIBCXX_MAJOR` to
the libc++ release Apple ships in that macOS version; `versions.env` documents the mapping.

## Publish a library

### How it works

A library is published under a hash of the files its `sources` patterns select, together with the
toolchain image, `supportedPlatforms`, the docker command, the `collect` mapping and the forwarded
environment variables that are set. There is no version to bump.
Every CI job that runs the shell hook `.buildkite/hooks/pre-command` (the Linux jobs) runs with `<LIBRARY>_NATIVE_BUILD=docker`
and the correct set of parameters (including credentials); the Windows jobs (`.buildkite/hooks/pre-command.bat`) set no mode, so they
only download (see below). When no artifact exists
for the current hash, the first job to build it uploads `<name>-<hash>.zip` and
`<name>-<hash>-debuginfo.zip`. Concurrent jobs that build binaries from the same sources (same hash) have their upload refused (the repository refuses to overwrite an artifact).

In this case, they download the published artifact, check that
it is usable and continue. Normally, pushing a change to the native
sources is all it takes.

Note: this means that artifacts are "immutable": a hash is final once published. To replace a bad
artifact, change the sources so that a new hash is generated.

What a job does when the hash has no published artifact depends on `<LIBRARY>_NATIVE_BUILD`:
- `docker`: builds every platform, and publishes it if it has credentials;
- `host`: builds the current platform from source, and never publishes;
- unset (or `artifactory`): download-only. It fails until a `docker` job has published the hash, and
  re-running it then is enough. This is what the Windows jobs started by
  `.buildkite/hooks/pre-command.bat` do.

So only download-only jobs need to wait for publication. This applies to any change to a hashed file,
including a comment in a `Makefile`.

### Build locally without publishing

Without `ARTIFACTORY_API_KEY` in the environment, nothing is ever uploaded:

```sh
VEC_NATIVE_BUILD=host ./gradlew --no-daemon :libs:simdvec:buildNativeLibrary    # current platform only
VEC_NATIVE_BUILD=docker ./gradlew --no-daemon :libs:simdvec:buildNativeLibrary  # every platform; logs "Skipping publish"
```

The binaries land in `libs/<library>/build/native-libs/<os>-<arch>/`, and the debug info stays where
the library's build wrote it (e.g. under `native/build/`).

When the current hash is already published, Gradle downloads it rather than building (the log will read `Using published <name> for hash <hash>`). To build anyway, you can use offline mode (`--offline`), which skips the
repository entirely.

Note that offline mode means that every other dependency of the build needs to be present locally, e.g. in the local Gradle cache.

### Publish from your machine

Normally you won't need this: you push your changes, and CI will build and publish the new artifact.
But in cases where you need to publish your locally built artifact (for example while CI credentials are expired) you need:

- docker, and an Artifactory identity token (Artifactory profile, "Generate an Identity Token")
  with deploy permission on the `elasticsearch-native` repository;
- the native sources exactly as they will be pushed: the hash is computed from your working tree;
- `CLANG_CXX` and `NATIVE_TOOLCHAIN_IMAGE` unset: both are part of the hash, so with either one set
  you would publish under a hash no other build computes.

```sh
env -u CLANG_CXX -u NATIVE_TOOLCHAIN_IMAGE VEC_NATIVE_BUILD=docker ARTIFACTORY_API_KEY=<token> \
  ./gradlew --no-daemon :libs:simdvec:buildNativeLibrary --rerun
```

`--rerun` is there because the credential is not a task input: after a docker build without it,
the task is up to date and would not run again just because a credential appeared. The log ends
with one of:

- `Published <name> for hash <hash>` and `Published <name> debug info for hash <hash>`: done.
- `<name> for hash <hash> was already published by another build`: some other build task published after we started, and was faster; nothing to do.
- `Using published <name> for hash <hash>`: it was already published, and nothing was built.

### Change the toolchain image

1. `./build_cross_toolchain_image.sh` (see *Add a system header*).
2. Update `toolchainImage` in the `build.gradle` of each library that should use it; libraries that
   do not need the new image can stay on the old one. The image is part of the hash, so the next CI
   run builds and publishes every library you moved.
