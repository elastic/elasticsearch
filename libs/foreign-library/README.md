# Java bindings to native libraries

`libs/foreign-library` is how Elasticsearch calls native code: a library's functions are declared as
annotated Java methods, and an annotation processor generates the Java Foreign Function and Memory
(FFM) code that loads the library and calls them. This document covers the Java side: writing the
bindings, keeping memory safe, and testing and benchmarking them. Building, publishing and the
cross-compilation toolchain are in [`libs/native-toolchain/README.md`](../native-toolchain/README.md).

| Project | What lives there |
|---|---|
| `libs/foreign-library` | The annotations, in package and module `org.elasticsearch.foreign` |
| `libs/foreign-library/processor` | The annotation processor that generates the bindings |
| `libs/foreign-library/testing` | Test support, in package and module `org.elasticsearch.foreign.testing` |

## Write the bindings

Declare the library as an interface annotated with `@LibrarySpecification`, or as an abstract class
when the bindings need Java wrappers (see *Bounds checks*). You can find a minimal example in
[`package-info.java`](src/main/java/org/elasticsearch/foreign/package-info.java). In the library's
project:

- apply the `elasticsearch.foreign-library` and `elasticsearch.foreign-api` Gradle plugins, and
  `requires org.elasticsearch.foreign;` in `module-info.java`;
- annotate every abstract method with `@Function("exact_c_symbol")` (or `@StructFactory` for struct factories);
- obtain the library with `LibraryProvider.lookupLibrary(FooLibrary.class)`.

The processor supports, besides plain downcalls:

- `String` parameters and return values, and `@WideString` for UTF-16 strings (Windows `*W` APIs);
- `@CaptureSystemError`, to read `errno` or `GetLastError` after a call;
- `@Variadic` functions;
- structs, with `@StructSpecification` and `@StructFactory`, and per-platform layouts with
  `@Offset` and `@StructSize`;
- `@Upcall`, for callbacks from native code;
- custom symbol and method-handle resolution, with the `symbolResolver` and `methodHandleResolver`
  attributes of `@LibrarySpecification`.

**Platforms.** `unavailableOn` on `@LibrarySpecification` lists the platforms the library is not built
for, and must match the `supportedPlatforms` of its native build. On those platforms
`LibraryProvider.lookupLibrary` returns `null` without loading anything. Decide how the library
degrades there, and document it: `libs/simdvec` and `libs/simdjson` fall back to Java code;
`libs/zstd` has no fallback and fails hard.

**C ABI and platform differences.**

- Use fixed-width types (`int32_t`, `int64_t`) in exported signatures: Windows is LLP64, so `long` is
  32 bits there.
- Paths differ (`\` vs `/`, and `;` vs `:` as the path separator; `es.nativelibs.path` is split on
  `File.pathSeparator`), and so do library file names.
- POSIX and Win32 APIs differ:
  `@CaptureSystemError` reports `errno` on POSIX or `GetLastError` on Windows, so it is only allowed
  in a library that `unavailableOn` restricts to one of the two.

## Bounds checks

For every `MemorySegment` parameter where bounds are know (meaning: they can be derived
from other function parameters), annotate them with a bounds-check annotation.
The generated code checks them before every call, and throws `IndexOutOfBoundsException`:

- `@VectorSegment(countParam = "n", elementBits = 8)`: a linear array of `n` elements;
- `@MatrixSegment(rowsParam, colsParam, elementBits, paddingBytesParam)`: rows x columns, with optional
  row padding;
- `@SlicedSegment(offsetParam, sizeParam)`: the range `[offset, offset + size)` of the segment.

`aligned = true` adds an alignment check that runs only with assertions enabled.

Checks that cannot be expressed with these annotations should go in a public method of an abstract-class specification, which
wraps a `protected abstract ..._raw` binding (see `SimdVecLibrary`): throw an exception for guarantees that should
always be checked in production, or `assert` for debug-only checks.

`@RawAddress` passes a native segment as a raw address, avoiding the shared-session acquire/release on
hot calls. The generated code keeps the segment reachable for the duration of the call.
NOTE: that does not mean the annotation guarantees that the associated arena is kept open:
it can't. If another thread closes a shared arena during the call, the native code reads or
writes freed memory. It's on you to ensure this does not happen.

## Memory should be allocated on the Java side

Wherever possible, native code does not allocate memory: no `malloc`/`calloc`/`realloc`, no C++
`new`, and no allocating standard containers (`std::vector`, `std::string`, ...) in exported functions
or anything they call. Inputs, outputs and scratch space are `MemorySegment`s that Java allocates from
an `Arena` and passes in, with their sizes as arguments.

This is what makes the rest of the safety model work. Memory owned by an `Arena` has a lifetime the
JVM enforces: a use after close fails in Java instead of corrupting native memory (except with
`@RawAddress`, see above). Its extent is visible to
the bounds-check annotations, which can only check the segments they are given. And tests can back it
with `GuardPageAllocator`, which cannot see memory native code allocated for itself.

- When the output size depends on the input, let the caller size the buffer: pass its capacity, and
  return the bytes needed or an error code (`stage1` in `SimdJsonLibrary` returns `-2` when the output
  exceeds its capacity). Avoid allocating the result in native code and returning a pointer.
- When native allocation is unavoidable, typically because a third-party library keeps its own state
  (e.g. the stage-1 context behind `SimdJsonLibrary.create`/`destroy`, or `zstd` internal buffers),
  consider exposing an explicit create/destroy pair. Tie the native object's lifetime to one Java owner that
  releases it deterministically (`close()`, try-with-resources), never to garbage collection.

## `@Critical`

By default a binding should take only off-heap (native) segments, and should not be annotated with `@Critical`.
`@Critical` is for functions that are critical in the JDK's sense, with a bounded worst-case duration; `@Critical` is
only needed by ES if we need to use heap segments. In that case, implement a separate `@Critical` overload
which takes heap segments, next to an off-heap twin without `@Critical`.
You can read more about this rule, its examples and the required JDK 21 fallback in the
[`Critical` Javadoc](src/main/java/org/elasticsearch/foreign/Critical.java).

## Tests and benchmarks

Every binding is covered by Java tests that call it through the Java API. Native code is tested from
Java, not with a native unit-test framework.

- **Guard pages.** `GuardPageAllocator` (`testImplementation project(':libs:foreign-library:testing')`)
  places data flush against an inaccessible page, so a one-byte native over-read or over-write crashes
  deterministically. Randomise or parameterise it against `Arena.ofConfined()`, create the arena per
  test (`@Before`/`@After`, not per suite -- mappings are a finite resource that can be exhausted by big suites), and guard it with
  `assumeTrue(GuardPageAllocator.isSupported())` (`GuardPageAllocator` is POSIX-only). See `SimdVecLibraryTests` and
  `SimdJsonLibraryTests` for usages.
- **Bad inputs.** Test what the bounds checks reject (`IndexOutOfBoundsException`), and that heap
  segments are rejected. Where a public wrapper guards a `_raw` binding, also call the `_raw` binding
  with inputs the wrapper would reject, to show the native code still stays in bounds.
- **JDK 21.** If a binding has a `@Critical` fallback adapter, run its tests on JDK 21 too
  (`-Druntime.java=21`).
- **Entitlements.** Extra native entitlements for tests go in
  `src/test/resources/META-INF/test-server-entitlement-policy.yaml` (see `libs/native`, `libs/gpu-codec`).

Benchmarks are built with JMH on top the Java bindings, in the same project: apply the
`elasticsearch.benchmark` plugin, put them in `src/benchmark/java`, and run
`./gradlew :libs:<library>:benchmark`. The plugin adds JMH to the `benchmark` source set and passes the
native library path to the forked JVMs as a JVM option. To add JVM options in `@Fork`, use
`jvmArgsAppend` or `jvmArgsPrepend`: `jvmArgs` replaces the options, and the path with them.
