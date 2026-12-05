#!/usr/bin/env bash
# Stop if a command fails (-e), a variable is unset (-u), or any command in a pipeline fails (pipefail).
set -euo pipefail

# Get this script's path (BASH_SOURCE[0]), take its folder (dirname), and move up one level (/..) to the project root.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Enter the running PySpark container; uv syncs locked dependencies before running main.
exec docker compose exec --workdir /workspace pyspark uv run --locked python -m spark_kafka_project.main
