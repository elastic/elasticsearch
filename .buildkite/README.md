# Elasticsearch CI Pipelines

This directory contains pipeline definitions and scripts for running Elasticsearch CI on Buildkite.

## Directory Structure

- [pipelines](pipelines/) - pipeline definitions/yml
- [scripts](scripts/) - scripts used by pipelines, inside steps
- [hooks](hooks/) - [Buildkite hooks](https://buildkite.com/docs/agent/v3/hooks), where global env vars and secrets are set

## Pipeline Definitions

Pipelines are defined using YAML files residing in [pipelines](pipelines/). These are mostly static definitions that are used as-is, but there are a few dynamically-generated exceptions (see below).

### Dynamically Generated Pipelines

Pull request pipelines are generated dynamically based on labels, files changed, and other properties of pull requests.

Non-pull request pipelines that include BWC version matrices must also be generated whenever the [list of BWC versions](../.ci/bwcVersions) is updated.

#### Pull Request Pipelines

Pull request pipelines are generated dynamically at CI time based on numerous properties of the pull request. See [scripts/pull-request](scripts/pull-request) for details.

#### BWC Version Matrices and CI Parts

Pipelines that include BWC version matrices or lists of CI parts (see [.ci/test-parts](../.ci/test-parts/README.md)) hold placeholders such as `$BWC_LIST`, `$BWC_STEPS` and `$CHECK_PARTS`. Each has a script next to it (e.g. [periodic.yml.sh](pipelines/periodic.yml.sh) for [periodic.yml](pipelines/periodic.yml)) that is the pipeline's `pipeline_file` in Buildkite. It runs [scripts/pipelines/render.ts](scripts/pipelines/render.ts), which fills in the placeholders when the pipeline is uploaded and prints the result.

`$BWC_STEPS` repeats the pipeline's `<name>.bwc-step.yml` once per version. The version lists come from `.ci/bwcVersions`, `.ci/snapshotBwcVersions` and `.ci/fwcVersions`, which are updated by running:

```bash
./gradlew updateCIBwcVersions
```

This also runs automatically during release procedures. The part lists come from `.ci/test-parts`. Nothing generated is committed, so edit the pipeline files directly.

## Node / TypeScript

Node (technically `bun`), TypeScript, and related files are currently used to generate pipelines for pull request CI. See [scripts/pull-request](scripts/pull-request) for details.
