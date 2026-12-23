#!/bin/bash

# Buildkite runs this as the pipeline_file. On main and newer branches it renders the pipeline next to it; this
# branch still commits generated pipelines (see .buildkite/README.md), so it prints the pipeline as it is.
set -euo pipefail

exec cat "${0%.sh}"
