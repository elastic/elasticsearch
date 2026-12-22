#!/bin/bash
#
# Sets the GCP spot agent settings that pipelines reference in their agents blocks:
#
#   GCP_SPOT_<size>_MACHINE_TYPE   e.g. n4d-standard-16
#   GCP_SPOT_<size>_DISK_TYPE      e.g. hyperdisk-balanced
#   GCP_SPOT_<size>_ZONES          comma-separated, e.g. asia-south2-a,asia-south2-b
#
# for <size> 8, 16 and 32, from the spot advisor's recommendations (`.shapes["n4-standard-<size>"].singleFamily`).
# Sourced by hooks/pre-command, so it runs on every job and must never fail it: when the file can't be fetched
# or a recommendation is missing or invalid, it falls back to defaults and prints a warning.
# A variable that is already set (e.g. in a pipeline's env) is kept.

GCP_SPOT_RECOMMENDATIONS_URL="${GCP_SPOT_RECOMMENDATIONS_URL:-https://storage.googleapis.com/elasticsearch-ci-spot-recommendations/spot-advisor/recommendations.json}"
GCP_SPOT_DEFAULT_DISK_TYPE="hyperdisk-balanced"
GCP_SPOT_DEFAULT_ZONES="asia-south2-a,asia-south2-b,asia-south2-c,us-east1-c,us-west1-b,us-west1-c"

spot_recommendations_warn() {
  echo "WARNING: spot recommendations: $*" >&2
}

# Prints "<machineType> <diskType> <zones>" for a shape's singleFamily recommendation.
# Returns non-zero when it is missing, not ok, or has a value that doesn't look like a GCP name.
spot_recommendation_for() {
  local json="$1" shape="$2" rec machine_type disk_type zones
  rec=$(jq -er --arg shape "$shape" '
    .shapes[$shape].singleFamily
    | select(.status == "ok")
    | select((.machineType | type) == "string" and (.diskType | type) == "string")
    | select((.zones | type) == "array" and (.zones | length) > 0 and all(.zones[]; type == "string"))
    | [.machineType, .diskType, (.zones | join(","))]
    | join(" ")' <<<"$json" 2>/dev/null) || return 1
  read -r machine_type disk_type zones <<<"$rec"
  [[ "$machine_type" =~ ^[a-z][a-z0-9]*-[a-z0-9-]+$ ]] || return 1
  [[ "$disk_type" =~ ^[a-z][a-z0-9-]*$ ]] || return 1
  [[ "$zones" =~ ^[a-z]+-[a-z]+[0-9]+-[a-z](,[a-z]+-[a-z]+[0-9]+-[a-z])*$ ]] || return 1
  echo "$machine_type $disk_type $zones"
}

# Exports GCP_SPOT_<size>_* from "<machineType> <diskType> <zones>", keeping values already set.
spot_recommendations_export() {
  local size="$1" machine_type disk_type zones var
  read -r machine_type disk_type zones <<<"$2"
  var="GCP_SPOT_${size}_MACHINE_TYPE"
  export "$var=${!var:-$machine_type}"
  var="GCP_SPOT_${size}_DISK_TYPE"
  export "$var=${!var:-$disk_type}"
  var="GCP_SPOT_${size}_ZONES"
  export "$var=${!var:-$zones}"
}

load_spot_recommendations() {
  local json="" rec size rec16=""

  if ! command -v jq >/dev/null 2>&1; then
    spot_recommendations_warn "jq not found, using defaults"
  elif ! json=$(curl -fsS --max-time 10 --retry 2 --retry-max-time 20 "$GCP_SPOT_RECOMMENDATIONS_URL"); then
    spot_recommendations_warn "could not download $GCP_SPOT_RECOMMENDATIONS_URL, using defaults"
    json=""
  elif ! jq -e '.shapes | type == "object"' <<<"$json" >/dev/null 2>&1; then
    spot_recommendations_warn "could not parse $GCP_SPOT_RECOMMENDATIONS_URL, using defaults"
    json=""
  fi

  for size in 16 32 8; do
    if [[ -n "$json" ]] && rec=$(spot_recommendation_for "$json" "n4-standard-$size"); then
      if [[ "$size" == "16" ]]; then
        rec16="$rec"
      fi
    elif [[ "$size" == "8" && -n "$rec16" ]]; then
      # No standard-8 recommendation yet: use the standard-16 one rather than the static defaults.
      echo "spot recommendations: no usable n4-standard-8 recommendation, using n4-standard-16's" >&2
      rec="$rec16"
    else
      if [[ -n "$json" ]]; then
        spot_recommendations_warn "no usable n4-standard-$size recommendation, using defaults"
      fi
      rec="n4d-standard-$size $GCP_SPOT_DEFAULT_DISK_TYPE $GCP_SPOT_DEFAULT_ZONES"
    fi
    spot_recommendations_export "$size" "$rec"
  done
}

load_spot_recommendations
