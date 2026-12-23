# elasticsearch-perf-artifacts

Builds Elasticsearch Linux tarballs on demand for ES Perf benchmarking and publishes them to the
ES Perf bucket, using the same CI agent images and Gradle setup as the rest of Elasticsearch CI.
Owned by Core/Infra. Access is via the `elasticsearch-team` Buildkite team. Tracking issue:
https://github.com/elastic/elasticsearch-team/issues/5993

## Triggering

Trigger the `elasticsearch-perf-artifacts` pipeline **at the commit to build**:

```yaml
- trigger: elasticsearch-perf-artifacts
  build:
    branch: main            # upstream branch containing the commit, or pull/<n>/head
    commit: "<full sha>"
    env:
      BUILD_TYPE: release   # snapshot (default) | release
      ARCHS: x86_64,aarch64 # default: both
```

The pipeline logic is loaded from the commit being built, so only commits that already contain
this pipeline can be built. Older commits fall back to Rally's own ES build.

Allowed commits:

- reachable from the given upstream branch (`main`, `lucene_snapshot*`, version branches), or
- reachable from `refs/pull/<n>/head` of a pull request opened by an Elastic org member or collaborator.

Forks are not supported.

## Output

Public, write-once objects in `es-perf-es-build-eu-west-1`:

```
https://es-perf-es-build-eu-west-1.s3.eu-west-1.amazonaws.com/elasticsearch/<sha>/<build_type>/<arch>/
  elasticsearch-<version>[-SNAPSHOT]-linux-<arch>.tar.gz
  elasticsearch-<version>[-SNAPSHOT]-linux-<arch>.tar.gz.sha512
  build-info.json
```

`build-info.json` is uploaded last and marks the set as complete. Only treat an artifact as
available once `build-info.json` exists. It records the version, build type, arch, commit, branch,
whether the commit passed intake, the ml-cpp build used and the Buildkite build URL.

If the complete set already exists, the pipeline builds nothing. Incomplete sets (e.g. after a
lifecycle expiry or an interrupted upload) are rebuilt. Concurrent requests for the same
`(sha, build_type, arch)` are serialised and the later one becomes a no-op.

## Build types

`snapshot` and `release` builds compile the same code but are not interchangeable at runtime:
`Build.current().isSnapshot()` is fixed at build time and controls feature flag defaults, ES|QL
snapshot-only syntax and several index setting defaults.

## ml-cpp

The tarball bundles the platform-specific ml-cpp binaries; beats is not part of the tarball.
One ml-cpp build is resolved per pipeline run and pinned by build id:

- `snapshot`: the ml-cpp build of the commit's ES DRA snapshot, else the latest ml-cpp DRA
  snapshot for the version, else the non-DRA prelert snapshot.
- `release`: the latest ml-cpp DRA staging build for the version. There is no fallback.

Right after a version bump, release builds fail until ml-cpp has published the new version.

## Failures

| Exit code | Meaning | Handling |
|---|---|---|
| 1 | The commit does not build | caller |
| 2 | Invalid request or commit not allowed | caller |
| 10 | Infra failure (credentials, upload, ml-cpp resolution) | retried automatically |

Failures on commits that passed `elasticsearch-intake` notify `#es-core-infra-alerts`.

## lucene_snapshot commits

`elasticsearch-lucene-snapshot-build-and-update` publishes the commit carrying the new Lucene
snapshot as `es-commit` build meta-data. Use it instead of the build's own commit, which is the
pre-bump commit.
