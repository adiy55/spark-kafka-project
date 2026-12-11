# spark-kafka-project

PySpark 4.3.0 project using Python 3.14, Kafka, and RustFS, with an optional
Hive Metastore 4.1.0 backed by PostgreSQL. Python dependencies are managed with uv.
Spark uses Java 21; the standalone Hive metastore uses Java 17. Both custom
images build natively on Apple Silicon and AMD64.

## Setup

Requires Docker with Compose.

If `.env` is missing, copy the template and set your credentials and host ports.

```bash
cp .env.example .env
```

**Base stack**

```bash
docker compose up -d --build
```

**Stack with Hive**

Set `POSTGRES_PASSWORD` in `.env` and start the stack with the Hive override.

```bash
docker compose -f docker-compose.yaml -f compose.hive.yaml up -d --build
```

Open JupyterLab at http://localhost:8888 using the token from `docker compose logs pyspark`.
Open the RustFS console at http://localhost:9001 using the credentials in `.env`.
Open Kafdrop at http://localhost:9003 to browse Kafka topics and messages.

The project is mounted at `/workspace`. Each app has its own entry point and
Spark session. From your computer, create the dimensions first:

```bash
bash scripts/run.sh dimensions
```

The dimensions job writes models, colors, and 20 cars as Parquet under
`DIMENSIONS_S3_PATH` (default `s3a://spark/data/dims`). Sensor generation and
enrichment read these files directly with explicit schemas.

Alert detection reads enriched sensor samples and publishes anomalies to
`KAFKA_ALERT_DATA_TOPIC`. The alert counter reads that topic on a 15-minute
processing schedule and prints up to 20 fixed 15-minute windows, oldest first.
If you already have a `.env` from an earlier setup, add this line before starting
the alert apps:

```dotenv
KAFKA_ALERT_DATA_TOPIC=alert-data
```

Then run the processing apps in separate terminals:

```bash
bash scripts/run.sh sensor-generator    # Terminal 1
bash scripts/run.sh sensor-enrichment   # Terminal 2
bash scripts/run.sh alerting-detection  # Terminal 3
bash scripts/run.sh alerting-counter    # Terminal 4
```

The script enters the existing `pyspark` container and uses native uv to sync
locked dependencies and run the selected app.
Ctrl+C uses Spark's existing handler; each app releases its resources in finally.

To regenerate dimensions after processing has started:

1. Stop `sensor-generator` with Ctrl+C.
2. Let `sensor-enrichment` finish processing the remaining Kafka records with the
   current dimensions, then stop it with Ctrl+C before overwriting the files it reads.
3. Run `bash scripts/run.sh dimensions` and wait for it to finish.
4. Restart `sensor-generator` and `sensor-enrichment` with the commands above.
   Keep the existing enrichment checkpoint so processing resumes at the saved
   Kafka offsets. Alert detection can keep running while dimensions are regenerated.

Start the containers first using the setup command above. `SPARK_UI_PORT` exposes
container port 4040 for the first Spark app's UI. Concurrent apps automatically
try subsequent UI ports, which are not published to the host.

If you are already in the container terminal, use the native uv commands
(run each processing app in its own terminal):

```bash
uv run --locked dimensions
uv run --locked sensor-generator
uv run --locked sensor-enrichment
uv run --locked alerting-detection
uv run --locked alerting-counter
```

Under `src/spark_kafka_project/`, app code lives in `apps/` and shared data contracts
live in `schemas/`, grouped into dimensions and sensors. All apps use the shared
Spark defaults. Each app has its own `settings.py` defining only the fields and
paths it uses. All read the same `.env`. Enrichment writes to
`KAFKA_SENSORS_SAMPLE_ENRICHED_TOPIC`, which alert detection reads.

Spark streaming queries store their checkpoints under `CHECKPOINTS_S3_PATH` in
`.env`. Keep that path stable across restarts so Spark can recover saved Kafka
offsets and query state.

## Benchmarks

### Dimension reads

The [dimension read benchmark notebook](notebooks/dimension_read_benchmark.ipynb)
compares reading the cars dimension through Hive and directly from S3, with and
without an explicit schema for the S3 reads. It times schema resolution separately
and summarizes read timings across repeated runs.

| Read method                       | Median (ms) | Min (ms) | Max (ms) |
| --------------------------------- | ----------: | -------: | -------: |
| Direct S3 with schema inference   |        46.9 |     43.8 |     71.6 |
| Direct S3 with an explicit schema |        29.5 |     26.0 |     53.4 |
| Hive table                        |        24.5 |     22.0 |    239.4 |

I kept direct S3 reads with an explicit schema. Supplying the schema cut the
median read time by 17.4 ms and brought it within 5 ms of Hive. The dimension
tables are small, and enrichment caches the joined lookup, so that difference is
unlikely to be noticeable in normal runs. Direct S3 also simplifies the Docker
setup by keeping the Hive Metastore and PostgreSQL containers optional.

Run the notebook in JupyterLab or VS Code after enabling Hive and
[registering the dimension tables](#optional-hive-tables).

### Sensor enrichment

The enrichment app caches the joined car, model, and color lookup before
broadcasting it.

```python
cars_lookup_df = self._get_cars_joined().cache()
cars_joined_df = F.broadcast(cars_lookup_df)
```

I compared two local Spark runs, one without caching and one with it. For each
run, I measured 98 batches of 20 sensor events, for a total of 1,960 events per
sample.

| Batch duration  | Without cache | With cache |
| --------------- | ------------: | ---------: |
| Median          |        622 ms |     618 ms |
| Mean            |        626 ms |     618 ms |
| 95th percentile |        676 ms |     633 ms |

The median was nearly unchanged. The 95th percentile was 43 ms lower with
caching, an improvement of about 6% in this sample.

To verify cache usage, I opened **SQL / DataFrame** in the Spark UI, selected a
completed batch, followed its **Sub Executions** link, and expanded **Plan
Details**. The **Final Plan** showed `InMemoryTableScan` beneath
`BroadcastExchange` on the dimension side of the `car_id` join.

## Connections

| Service                   | From your computer        | From containers                |
| ------------------------- | ------------------------- | ------------------------------ |
| Kafka                     | `localhost:9092`          | `kafka:19092`                  |
| Kafdrop                   | `http://localhost:9003`   | `http://kafdrop:9000`          |
| RustFS S3                 | `http://localhost:9000`   | `http://rustfs:9000`           |
| Hive Metastore (optional) | `thrift://localhost:9083` | `thrift://hive-metastore:9083` |

Host ports can be changed in `.env`. The `spark` bucket is created automatically.

See [support and troubleshooting](docs/SUPPORT.md) for missing-bucket errors and creation steps.

## Optional Hive tables

If you started the stack with Hive in [Setup](#setup), register the dimensions
after generating them. Hive initializes its PostgreSQL schema on first startup
with an empty volume.

```bash
bash scripts/run.sh hive-dimensions
```

`hive-dimensions` registers external tables over the existing Parquet files.
You can then run `SELECT * FROM default.cars` in a Spark session in JupyterLab.

Regenerating the dimensions overwrites the same Parquet locations. In an open
Spark session, run `REFRESH TABLE default.cars` (and the other tables as needed)
after a refresh to invalidate cached file metadata. If you move the files by
changing `DIMENSIONS_S3_PATH`, update the registered table locations in Hive too.

## VS Code

Install the recommended extensions and run **Dev Containers: Reopen in Container**.
Use `/opt/venv/bin/python` as the interpreter and notebook kernel. Pylance provides
autocomplete and hover documentation. Ruff formats, sorts imports, and removes
unused imports on save; Pylint handles general linting.

Run the checks from the container terminal (or locally after `uv sync`):

```bash
uv run --locked ruff format --check src docker
uv run --locked pylint 'src/**/*.py' 'docker/*.py'
uv run --locked pyright
```

## Runtime image and security checks

Compose uses the `pyspark-dev` target, which includes JupyterLab, Git, and the
`dev` dependency group. The default Docker build uses the `pyspark` runtime
target, which excludes notebooks, lint/type-check tools, Node.js, and uv.

The runtime image starts `sensor-enrichment` by default. Override its command
with `dimensions`, `sensor-generator`, `alerting-detection`, or `alerting-counter`
to run another app.
These commands are installed from `[project.scripts]` and are also used by the shell launcher.

```bash
docker build --pull --no-cache -t spark-kafka-project-pyspark:runtime .
docker build --pull --no-cache --target hive-metastore \
  -t spark-kafka-project-metastore:dev .
docker scout cves --only-severity critical,high spark-kafka-project-pyspark:runtime
docker scout cves --only-severity critical,high spark-kafka-project-metastore:dev
```

See [security notes](docs/security.md) for compatibility constraints and remaining
upstream vulnerabilities.

## Stop

```bash
docker compose down
```

Use the Hive override to stop a Hive-enabled stack.

```bash
docker compose -f docker-compose.yaml -f compose.hive.yaml down
```

Data persists in Docker volumes. Adding `--volumes` deletes that data.
