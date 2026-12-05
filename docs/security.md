# Container security

The runtime target is `pyspark`; Compose deliberately selects `pyspark-dev` for
the course's Jupyter/VS Code workflow. Notebook dependencies are in the
`notebook` group, included by `dev`. Runtime installs use
`uv sync --locked --no-default-groups`, and the final runtime removes uv.
Unused base-image pip/setuptools installations are removed from both targets;
uv continues to manage the application environment.

## Dependency compatibility

- PySpark and `spark-sql-kafka-0-10_2.13` use the same version, 4.3.0.
- Python is 3.14 and Spark's Java runtime is 21. Lint and type-check targets match.
- Spark's Hadoop client and `hadoop-aws` are aligned at 3.5.0, with the matching
  AWS SDK v2 bundle resolved by Maven.
- The standalone Hive metastore is 4.1.0, using Hadoop 3.4.1, `hadoop-aws` 3.4.1,
  and AWS SDK v2 bundle 2.24.6. Its distribution is copied onto a refreshed
  Temurin Java 17/Ubuntu runtime. It no longer requires AMD64 emulation on ARM.
- S3 credentials providers use the AWS SDK v2 class names in both runtimes.
- The metastore contains PostgreSQL JDBC 42.7.15; the obsolete bundled driver
  is removed before copying the replacement. Spark and Hive connector directories
  remain separate so their Hadoop and SDK versions cannot overwrite each other.
- OS package security updates run during image builds. Rebuild regularly with
  `--pull --no-cache` to pick up refreshed images and package repositories.
- Compose retains a network name with hyphens for valid metastore hostnames.
  The name includes the Compose project name to preserve isolation between
  deployments. Custom project names should use letters, digits, and hyphens,
  without underscores.

Spark 4.3 supports metastore clients through Hive 4.1.0; this is why the metastore
is pinned to 4.1.0 rather than selecting an unrelated latest Hive tag. Hive's
`schematool -initOrUpgradeSchema` initializes new databases and upgrades existing
schemas, followed by validation. Back up PostgreSQL before the first upgraded
start; retain that backup if you need to roll back. Never reset volumes to work
around an incompatible schema.

Sources: [Spark 4.3.0 release](https://spark.apache.org/releases/spark-release-4-3-0.html),
[Spark runtime requirements](https://spark.apache.org/docs/4.3.0/),
[Hive compatibility](https://spark.apache.org/docs/4.3.0/sql-data-sources-hive-tables.html#interacting-with-different-versions-of-hive-metastore),
[Hive image architectures](https://hub.docker.com/r/apache/hive/tags),
[PostgreSQL JDBC security release](https://jdbc.postgresql.org/changelogs/2026-11-23-42.7.15-release/).

## Repeatable scans

Build and scan both deployed images independently. The Hive Docker stage is
not part of the final PySpark filesystem. A scan of only the default Docker
target does not assess the metastore, Kafka, Kafdrop, RustFS, or PostgreSQL.

```bash
docker compose build --pull --no-cache
docker build --pull --no-cache -t spark-kafka-project-pyspark:runtime .
docker scout cves --only-severity critical,high spark-kafka-project-pyspark:runtime
docker scout cves --only-severity critical,high spark-kafka-project-pyspark:dev
docker scout cves --only-severity critical,high spark-kafka-project-metastore:dev
```

Add `--only-fixed` to prioritize actionable findings, but retain an unfiltered
report so unfixed findings remain visible. Use `--locations` to distinguish
bundled/shaded dependencies from standalone JARs. Export SARIF with
`--format sarif --output <report>.sarif` for before/after comparisons.

Do not interpret a successful build or integration check as a clean vulnerability
scan. Spark/Hadoop/Hive still bundle old Java dependencies, and the development
target intentionally contains additional tools. Residual findings must be
tracked against upstream fixes and the actual use/exposure of each component.
These images retain the existing local course security model; this remediation
does not make the stack a hardened public production deployment.

## Upgrade verification on December 5, 2026

Built development, runtime and metastore images natively on Apple Silicon.
Verified Python 3.14 workers, Spark 4.3/Java 21/Hadoop 3.5 computation, isolated
dimension writes and reads in S3, one 20-event generator batch with JSON UUIDs
and UTC timestamps, Spark Kafka batch read/write, and bounded Kafka streaming
with an S3 checkpoint. Hive table creation and query passed. A temporary managed
table in the existing default database used `s3a://spark/warehouse`.

Fresh PostgreSQL schema initialization and the existing 3.1.0-to-4.1.0 migration
both passed validation. The pre-upgrade metadata backup is retained locally;
only temporary verification tables, topics and S3 objects were removed.
The runtime console entry point imports the actual application main, with uv
and Jupyter excluded from that image.

Ruff checks/formatting and Pyright pass. Pylint reports existing source
documentation/style warnings (7.80/10), with no error or fatal diagnostics.
The upgrade recipe was checked for failed backups, failed archive listing and
repeated successful runs. No AMD64 build or new CVE scan was performed.

## Historical scan results on December 4, 2026

These counts describe the previous Python 3.10/Spark 3.5/Hive 3 stack. They are
not scan results for the upgraded images. Re-run the commands above to assess
the current stack; newer versions alone do not establish a clean scan.

Distinct high/critical CVE IDs reported by Docker Scout 1.26.0:

| Image | Before | After | Remaining critical / high |
| --- | ---: | ---: | ---: |
| PySpark runtime | 152 in original development image | 89 | 6 / 83 |
| PySpark development | 152 in original development image | 137 | 7 / 130 |
| Hive metastore | 199 | 186 | 45 / 141 |

The original baseline was `dockerfile-security-scan:local` for PySpark and
`spark-kafka-project-metastore:dev` for Hive. These counts deduplicate CVE IDs
within each image; one CVE can affect multiple packages and files. The runtime
and development targets intentionally have different contents, so the runtime
reduction includes removing development dependencies as well as updates.

Remaining critical runtime findings include transitive ZooKeeper, Netty,
Avro, Derby, Kerby, and the unmaintained Jackson 1.x library. The metastore
retains additional findings in its supported legacy Hive/Hadoop dependency
tree. These are recorded limitations, not suppressed or resolved findings.
The development target retains Node/npm and Python notebook findings absent
from the runtime image. Recheck counts after future upstream releases.

## Historical verification performed during remediation

Verification completed on the previous Spark 3.5 stack: local Spark computation, Kafka
Structured Streaming, Hive table creation/query, and the S3 Parquet round trip
passed. Temporary test resources were removed afterward. The final development
image passed lockfile consistency, Ruff checks/formatting, and Pyright.
Full-source Pylint still reports existing car-generator import and
docstring/style issues; those source files were not changed by this remediation.
