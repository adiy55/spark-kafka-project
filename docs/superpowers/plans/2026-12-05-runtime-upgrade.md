# Python and Spark Runtime Upgrade Implementation Plan

> Execute inline with the executing-plans skill. Do not commit or add a test folder.

**Goal:** Run the existing generator and storage integrations on Python 3.14,
Spark 4.3.0, and a native ARM64 Hive 4.1.0 metastore.

**Architecture:** Keep the Python-based Spark image and separate development/runtime
targets. Match Kafka to Spark 4.3.0/Scala 2.13, S3 libraries to each component's
Hadoop version, and retain the existing services and persistent volumes.

**Versions:** Python 3.14; Spark 4.3.0; Spark Java 21; Hive 4.1.0 on its supported
Java 17 runtime; Spark Hadoop 3.5.0; Hive Hadoop 3.4.1. Hive 4.1.0 is chosen because
it is ARM64 and is explicitly listed in Spark 4.3's supported metastore clients.

**Constraints:** No commits, no test directory, no deletion of existing data.
Work in the user's checkout so Docker's existing project mount continues to work.
Use temporary scripts and temporary integration resources for verification.

## Steps

- [x] Update `.python-version`, Python constraints/tool targets, development tools,
  application entry point, and `uv.lock`. Verify dependency resolution for 3.14.
- [x] Update `Dockerfile`, connector POM, Spark/Hive S3 configuration and native
  Hive image; remove the forced AMD64 platform. Keep the two Hadoop/SDK dependency
  sets separate and use AWS SDK v2 environment credentials providers.
- [x] Back up the existing PostgreSQL metastore before applying Hive's supported
  schema initialization/upgrade command. Rebuild the development/runtime images
  and metastore; recreate affected containers without removing volumes.
- [x] Verify versions and ARM64 architecture, settings, Python imports, Spark
  computation, Python worker execution, Parquet S3 round trip, Hive table
  creation/query, Python Kafka event serialization, and Spark Kafka read/write.
  Remove only temporary verification resources. Run Ruff, Pyright and Pylint.
- [x] Update README, troubleshooting and security notes with the selected versions,
  upgrade behavior, validation results and limitations; review the final diff.

## Review focus

- Fresh and existing metastore databases must both start; failed schema operations
  must fail visibly instead of resetting metadata.
- No AMD64-only stage may silently force the new metastore to use emulation.
- AWS SDK v1 credential names and Scala 2.12 connector JARs must not remain active.
- Driver and Python workers must use Python 3.14 and application entry points must
  import the real `main` function.
- Do not run the unbounded event generator or overwrite the user's dimension data
  during verification; use uniquely named paths, tables and topics.

## Evidence and progress

- Baseline: clean checkout at `762a5e3`; existing metastore schema 3.1.0, zero tables.
- Confirmed ARM64 manifests for Spark 4.3.0 and standalone Hive 4.1.0.
- Spark 4.3.0's published POM specifies Hadoop 3.5.0. Hive 4.1.0's image specifies
  Hadoop 3.4.1. Hadoop 3.4+ uses AWS SDK v2.
- Local Python 3.14 dependency resolution, Ruff checks/formatting and Pyright pass.
  Pylint reports existing source documentation/style warnings (7.80/10), with no
  error/fatal diagnostics.
- Built development, runtime and Hive images on ARM64. Verified runtime entry
  point imports the application's real main; uv and Jupyter are absent there.
- Backed up metadata to ignored `work/backups/metastore-before-hive4.dump` and
  tagged prior custom images `:before-upgrade`. Both fresh initialization in an
  isolated database and the existing 3.1.0-to-4.1.0 schema upgrade validated.
- Spark 4.3 uses `~/.ivy2.5.2` for Hive client resolution. Updated the existing
  cache-volume mount and Spark setting together so downloaded JARs persist.
- All isolated live integration checks passed: S3 dimensions, Python worker
  execution, 20 JSON/UTC Kafka events, Spark Kafka batch/streaming and Hive table
  round trip. Temporary resources were removed. The empty default database now
  uses `s3a://spark/warehouse`, verified with an actual temporary managed table.
- Final fresh-context review found a backup-recipe issue: a repeated run could
  overwrite the prior dump and continue after failure. Reproduced both failures
  in a temporary shell check, then fixed the recipe with unique filenames and
  success guards. Failed dump/list and repeated-success cases now pass. No
  remaining code-review findings. No commits or test folders were created.
- Verification scope: native ARM64 builds; AMD64 was not built. Historical CVE
  counts remain labeled as previous-stack results; no new scan was performed.
- Final images were rebuilt and affected containers recreated successfully.
  A fresh `uv run --locked` process reused all 279 Hive client JARs from the
  volume without downloads and confirmed the default warehouse. Final checks
  found no temporary Hive databases, Kafka topics or S3 objects remaining.
  Git HEAD remains `762a5e3` and the index is unchanged.
