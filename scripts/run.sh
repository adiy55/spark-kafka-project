#!/usr/bin/env bash
# Stop if a command fails (-e), a variable is unset (-u), or any command in a pipeline fails (pipefail).
set -euo pipefail

# Get this script's path (BASH_SOURCE[0]), take its folder (dirname), and move up one level (/..) to the project root.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

usage() {
    echo "Usage: bash scripts/run.sh <dimensions|hive-dimensions|sensor-generator|sensor-enrichment|alerting-detection|alerting-counter>"
    echo "Run dimensions first, then each processing app in its own terminal."
}

if [[ $# -gt 1 ]]; then
    usage >&2
    exit 2
fi

case "${1:-}" in
    dimensions|hive-dimensions|sensor-generator|sensor-enrichment|alerting-detection|alerting-counter) ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac

# Enter the running PySpark container; uv syncs locked dependencies before running the selected app.
exec docker compose exec --workdir /workspace pyspark uv run --locked "$1"
