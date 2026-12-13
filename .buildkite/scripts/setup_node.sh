#!/bin/bash

cd .buildkite

# Node.js, pnpm (via corepack) and the packages in pnpm-lock.yaml are pre-warmed
# in the elasticsearch-* CI agent images (ci-agent-images
# vm-images/elasticsearch/scripts/node.sh + node-cache.sh). Prefer those caches
# and only go to the network for whatever is missing, with retries, so a short
# registry/CDN blip doesn't fail the pre-command hook.
# See https://github.com/elastic/elasticsearch-team/issues/5544
_setup_node_retry() {
  local attempt
  for attempt in 1 2 3; do
    if "$@"; then
      return 0
    fi
    if [[ $attempt -lt 3 ]]; then
      echo "'$*' failed (attempt ${attempt}/3), retrying in $((attempt * 10))s..." >&2
      sleep $((attempt * 10))
    fi
  done
  echo "'$*' failed after 3 attempts" >&2
  return 1
}

_install_nvm() {
  curl -fsSL https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.4/install.sh | bash
}

# Don't do this part on Windows
if ! command -v choco > /dev/null; then
  # nvm is a shell function, so `command -v nvm` can't detect a baked install;
  # check for nvm.sh instead and only run the installer when it's missing.
  export NVM_DIR="$HOME/.nvm"
  if [[ ! -s "$NVM_DIR/nvm.sh" ]]; then
    _setup_node_retry _install_nvm
  fi
  # --no-use: sourcing nvm.sh otherwise fails under `set -e` when no Node.js
  # is installed yet; the version is selected explicitly below.
  # shellcheck source=/dev/null
  source "$NVM_DIR/nvm.sh" --no-use

  # Use an installed Node.js matching .nvmrc (e.g. baked into the image) and
  # only download one if none is installed. A plain `nvm install` resolves the
  # .nvmrc version against the newest remote release on every job.
  if ! nvm use > /dev/null 2>&1; then
    echo "No installed Node.js matches .buildkite/.nvmrc ($(cat .nvmrc)); installing it"
    _setup_node_retry nvm install
  fi
  command -v node > /dev/null || { echo "ERROR: 'node' not on PATH after nvm install"; exit 1; }
fi

# pnpm install runs on all platforms, including Windows (where nvm is not used
# but node is pre-installed via the CI agent image).
if ! command -v pnpm > /dev/null; then
  corepack enable pnpm
fi
# Retrying also covers corepack's first-use download of pnpm itself, which is
# a single attempt with a 30s timeout.
_setup_node_retry pnpm install --frozen-lockfile --prefer-offline

unset -f _setup_node_retry _install_nvm

cd -
