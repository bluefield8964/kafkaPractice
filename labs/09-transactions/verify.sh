#!/usr/bin/env bash
set -euo pipefail
# The Java lab exits nonzero when its Kafka assertions fail.
exec bash "$(dirname "$0")/run.sh"
