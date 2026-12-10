#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
command -v mvn >/dev/null
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=transactions"
