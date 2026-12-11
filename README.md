# spark-kafka-project

PySpark 4.3.0 project using Python 3.14, Kafka, RustFS, and Hive Metastore
4.1.0 backed by PostgreSQL. Python dependencies are managed with uv.
Spark uses Java 21; the standalone Hive metastore uses Java 17. Both custom
images build natively on Apple Silicon and AMD64.

## Setup

Requires Docker with Compose.

For an existing Hive 3 installation, follow the [upgrade steps](#upgrading-from-hive-3)
before starting the new images.

```bash
cp .env.example .env
# Set credentials and available host ports in .env.
docker compose up -d --build
docker compose logs pyspark
```

Open JupyterLab at http://localhost:8888 using the token from the logs.
Open the RustFS console at http://localhost:9001 using the credentials in `.env`.
Open Kafdrop at http://localhost:9003 to browse Kafka topics and messages.

The project is mounted at `/workspace`. Each app has its own entry point and
Spark session. From your computer, create the dimensions first:

```bash
bash scripts/run.sh dimensions
```

This writes models, colors, and 20 cars under `DIMENSIONS_S3_PATH` (default
`s3a://spark/data/dims`). The processing apps reuse these files across restarts.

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
paths it uses. All read the same `.env`. Enrichment and alert detection keep
separate checkpoints under `CHECKPOINTS_S3_PATH`. Enrichment writes to
`KAFKA_SENSORS_SAMPLE_ENRICHED_TOPIC`, which alert detection reads.

## Sensor enrichment benchmark

The enrichment app caches the joined car, model, and color lookup before
broadcasting it.

```python
cars_lookup_df = self._get_cars_joined().cache()
cars_joined_df = F.broadcast(cars_lookup_df)
```

I compared two local Spark runs, one without caching and one with it. For each
run, I measured 98 batches of 20 sensor events, for a total of 1,960 events per
sample.

| Batch duration | Without cache | With cache |
| --- | ---: | ---: |
| Median | 622 ms | 618 ms |
| Mean | 626 ms | 618 ms |
| 95th percentile | 676 ms | 633 ms |

The median was nearly unchanged. The 95th percentile was 43 ms lower with
caching, an improvement of about 6% in this sample.

To verify cache usage, I opened **SQL / DataFrame** in the Spark UI, selected a
completed batch, followed its **Sub Executions** link, and expanded **Plan
Details**. The **Final Plan** showed `InMemoryTableScan` beneath
`BroadcastExchange` on the dimension side of the `car_id` join.

## Connections

| Service | From your computer | From containers |
| --- | --- | --- |
| Kafka | `localhost:9092` | `kafka:19092` |
| Kafdrop | `http://localhost:9003` | `http://kafdrop:9000` |
| RustFS S3 | `http://localhost:9000` | `http://rustfs:9000` |
| Hive Metastore | `thrift://localhost:9083` | `thrift://hive-metastore:9083` |

Host ports can be changed in `.env`. The `spark` bucket is created automatically;
Hive table files are stored under `s3a://spark/warehouse`.

See [support and troubleshooting](docs/SUPPORT.md) for missing-bucket errors and creation steps.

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

## Upgrading from Hive 3

When upgrading an existing installation from Hive 3, back up the metastore first:

```bash
mkdir -p work/backups &&
backup_path=$(mktemp work/backups/metastore-before-hive4.XXXXXX) &&
docker compose exec -T postgres pg_dump -U hive -d metastore --format=custom \
  > "$backup_path" &&
docker compose exec -T postgres pg_restore --list < "$backup_path" > /dev/null &&
docker compose up -d --build pyspark hive-metastore
```

Each run creates a separate backup and starts the upgrade only if the dump succeeds
and its contents can be listed. Hive initializes a fresh database or upgrades
existing metadata on startup. It does not delete your volumes. Rolling back Hive
after a schema upgrade requires restoring the database backup as well as the old image.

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

Data persists in Docker volumes. Adding `--volumes` deletes that data.
