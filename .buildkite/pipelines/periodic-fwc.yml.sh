#!/bin/bash

# Buildkite runs this as the pipeline_file. It prints the pipeline next to it, with its version and part lists filled in.
set -euo pipefail

exec node .buildkite/scripts/pipelines/render.ts "${0%.sh}"
