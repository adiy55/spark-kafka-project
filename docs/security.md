# Container security

The runtime target is `pyspark`; Compose deliberately selects `pyspark-dev` for
the course's Jupyter/VS Code workflow. Notebook dependencies are in the
`notebook` group, included by `dev`. Runtime installs use
`uv sync --locked --no-default-groups`, and the final runtime removes uv.
Unused base-image pip/setuptools installations are removed from both targets;
uv continues to manage the application environment.

## Dependency compatibility

- PySpark and `spark-sql-kafka-0-10_2.12` use the same version, 3.5.10.
- Python remains 3.10 and Spark's Java runtime remains 11.
- Spark's Hadoop client and `hadoop-aws` remain aligned at 3.3.4.
- Hive remains 3.1.3 with Hadoop 3.1.0 and its matching S3 connector/SDK.
  Its distribution is copied onto a refreshed Temurin Java 8/Ubuntu runtime.
- The metastore contains PostgreSQL JDBC 42.7.15; the obsolete bundled driver
  is removed before copying the replacement. Unused Spark 2.3 query-engine
  libraries and WebHCat are removed from this metastore-only image.
- OS package security updates run during image builds. Rebuild regularly with
  `--pull --no-cache` to pick up refreshed images and package repositories.
- Compose uses a network name with hyphens because Hive 3.1 canonicalizes its
  metastore hostname into a URI; underscores in the generated network name
  caused URI validation to fail during the integration test. The name includes
  the Compose project name to preserve isolation between deployments. Custom
  project names should use letters, digits, and hyphens, without underscores.

Spark 3.5 supports metastore clients through Hive 3.1.3. A Hive 4 upgrade requires
a coordinated Spark/Java migration and explicit metastore schema planning;
this change does not migrate the database or replace individual transitive JARs.

Sources: [Spark 3.5.10 release](https://spark.apache.org/releases/spark-release-3-5-10.html),
[Spark runtime requirements](https://spark.apache.org/docs/3.5.10/),
[Hive compatibility](https://spark.apache.org/docs/3.5.10/sql-data-sources-hive-tables.html#interacting-with-different-versions-of-hive-metastore),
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

## Scan results on December 4, 2026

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

## Verification performed during remediation

Verification completed on the updated stack: local Spark computation, Kafka
Structured Streaming, Hive table creation/query, and the S3 Parquet round trip
passed. Temporary test resources were removed afterward. The final development
image passed lockfile consistency, Ruff checks/formatting, and Pyright.
Full-source Pylint still reports existing car-generator import and
docstring/style issues; those source files were not changed by this remediation.
