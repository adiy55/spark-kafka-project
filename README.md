# spark-kafka-project

I built this project for the Big Data Engineering course at Naya College. It uses
Spark and Kafka to process simulated vehicle sensor readings and flag unusual
speed, gear, or RPM values.

## Tech stack

- **Processing** - Python 3.14, PySpark 4.3.0, and Java 21
- **Event streaming** - Apache Kafka
- **Storage** - RustFS (S3-compatible), with Parquet files for dimension data
- **Notebooks** - JupyterLab for running the benchmark and exploring data
- **Local development** - Docker Compose, uv, pytest, Ruff, Pylint, and
  Pyright for type checking. See [Linting and type checking](#linting-and-type-checking).
- **Optional catalog** - Hive Metastore 4.1.0 on Java 17, backed by PostgreSQL.
  The pipeline reads dimensions directly from RustFS. Hive is used in the
  [dimension-read benchmark](#dimension-reads).

### Design

```mermaid
flowchart LR
    D[Dimensions] --> S[(RustFS)]
    S --> G[Sensor generator]
    S --> E[Sensor enrichment]
    G -->|Kafka · sensor samples| E
    E -->|Kafka · enriched samples| A[Alert detection]
    A -->|Kafka · alerts| C[Alert counter]
    C --> T[Terminal]
```

#### Dimensions

Writes car models, colors, and cars as Parquet files in RustFS.
[Model and color logic](src/spark_kafka_project/apps/dimensions/model_creation.py) ·
[Car generator](src/spark_kafka_project/apps/dimensions/cars_generator.py)

```mermaid
flowchart LR
    D[Dimensions] --> M[("RustFS: car_models")]
    D --> C[("RustFS: car_colors")]
    D --> A[("RustFS: cars")]
```

#### Sensor generator

Reads cars from RustFS and publishes simulated sensor readings to `sensors-sample`.
[Generator logic](src/spark_kafka_project/apps/sensor_generator/data_generator.py)

```mermaid
flowchart LR
    A[("RustFS: cars")] --> G[Sensor generator]
    G --> K["Kafka: sensors-sample"]
```

#### Sensor enrichment

Joins sensor readings with car, model, and color data, calculates expected gear,
and publishes the enriched readings to `samples-enriched`.
[Enrichment logic](src/spark_kafka_project/apps/sensor_enrichment/data_enrichment.py)

```mermaid
flowchart LR
    I["Kafka: sensors-sample"] --> E[Sensor enrichment]
    A[("RustFS: cars")] --> E
    M[("RustFS: car_models")] --> E
    C[("RustFS: car_colors")] --> E
    E --> O["Kafka: samples-enriched"]
```

#### Alert detection

Checks enriched readings for abnormal speed, gear, or RPM and publishes alerts to
`alert-data`. [Detection logic](src/spark_kafka_project/apps/alerting_detection/alert_detection.py)

```mermaid
flowchart LR
    I["Kafka: samples-enriched"] --> D[Alert detection]
    D --> O["Kafka: alert-data"]
```

#### Alert counter

Reads `alert-data` and prints running alert counts and maximum speed, gear, and
RPM to the terminal every 15 minutes.
[Counter logic](src/spark_kafka_project/apps/alerting_counter/alert_counter.py)

```mermaid
flowchart LR
    K["Kafka: alert-data"] --> C[Alert counter]
    C --> T[Terminal]
```

**Example terminal output**

```text
-------------------------------------------
Batch: 0
-------------------------------------------
+-----------+------------+------------+-------------+-------------+------------+-----------+
|num_of_rows|num_of_black|num_of_white|num_of_silver|maximum_speed|maximum_gear|maximum_rpm|
+-----------+------------+------------+-------------+-------------+------------+-----------+
|6507       |328         |977         |0            |200          |7           |8000       |
+-----------+------------+------------+-------------+-------------+------------+-----------+
```

## How to run

Requires Docker with Compose. Run these commands from the project root.

```bash
# Create .env if it is missing, then set credentials and host ports in it.
test -e .env || cp .env.example .env
```

```bash
# Start the base stack.
docker compose up -d --build
```

```bash
# To run with Hive, set POSTGRES_PASSWORD in .env and use the Hive override.
docker compose -f docker-compose.yaml -f compose.hive.yaml up -d --build
```

### Run the apps

After starting the stack, run `dimensions` first and wait for it to finish.

```bash
bash scripts/run.sh dimensions
```

Then run the processing apps in separate terminals:

```bash
bash scripts/run.sh sensor-generator    # Terminal 1
bash scripts/run.sh sensor-enrichment   # Terminal 2
bash scripts/run.sh alerting-detection  # Terminal 3
bash scripts/run.sh alerting-counter    # Terminal 4
```

Stop running apps with **Ctrl+C**.

For dimension refreshes and restarts, see [Support](docs/SUPPORT.md#regenerate-dimensions).

### VS Code dev container

The project includes a [VS Code dev container configuration](.devcontainer/devcontainer.json).

Run an app by name from the VS Code terminal inside the container. This example
creates the dimensions.

```bash
uv run --locked dimensions
```

### Cleanup

```bash
# Stop the base stack.
docker compose down
```

```bash
# Stop the Hive-enabled stack.
docker compose -f docker-compose.yaml -f compose.hive.yaml down
```

Add `--volumes` to the matching command to delete the stack's stored data.

### Run tests with Docker

```bash
# From your computer, run pytest in a temporary Spark development container.
bash scripts/test.sh -q
```

```bash
# From the dev container.
python -m pytest -q
```

```bash
# Run only the alert detection test in a temporary container.
bash scripts/test.sh -q -k alert_detection
```

## Performance tuning

### Dimension reads

- I tested direct S3 reads with and without an explicit schema alongside Hive
  reads. I timed schema resolution separately. [Jupyter benchmark notebook](notebooks/dimension_read_benchmark.ipynb)
- I kept direct S3 reads with an explicit schema. It cut the median by 17.4 ms and
  came within 5 ms of Hive. The dimension tables are small, and enrichment
  caches the lookup.

| Read method                       | Median (ms) | Min (ms) | Max (ms) |
| --------------------------------- | ----------: | -------: | -------: |
| Direct S3 with schema inference   |        46.9 |     43.8 |     71.6 |
| Direct S3 with an explicit schema |        29.5 |     26.0 |     53.4 |
| Hive table                        |        24.5 |     22.0 |    239.4 |

After enabling Hive and [registering the dimension tables](#optional-hive-tables),
open the notebook in JupyterLab. For VS Code, follow the
[steps to attach to the Hive-enabled container](docs/SUPPORT.md#hive-tables-are-missing-in-jupyterlab).

#### Optional Hive tables

After starting the [Hive stack](#how-to-run) and generating the dimensions,
register the Parquet files as external tables.

```bash
bash scripts/run.sh hive-dimensions
```

- After starting the notebook's Spark session (`sc`), query the table with
  `sc.sql("SELECT * FROM default.cars").show()`.
- Regenerating dimensions overwrites the Parquet files in place. The existing
  Hive tables still point to those paths. If an open Spark session already
  queried a table, clear its cached file metadata with `REFRESH TABLE`, for
  example `REFRESH TABLE default.cars`. A fresh Jupyter kernel reads the new
  files directly.
- If `DIMENSIONS_S3_PATH` changes, update the registered Hive table locations.
- When upgrading Hive, back up PostgreSQL before starting the new version. The
  metastore can migrate its catalog schema on startup.

### Sensor enrichment

The enrichment app caches the joined car, model, and color lookup before
broadcasting it.

```python
cars_lookup_df = self._get_cars_joined().cache()
cars_joined_df = F.broadcast(cars_lookup_df)
```

I verified cache usage in the Spark UI. In **SQL / DataFrame**, I selected a
completed batch, followed its **Sub Executions** link, and expanded **Plan
Details**. The **Final Plan** showed `InMemoryTableScan` beneath
`BroadcastExchange` on the dimension side of the `car_id` join.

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

## UIs

### JupyterLab

Open JupyterLab at http://localhost:8888 using the token from `docker compose logs pyspark`.

### RustFS console

Open the RustFS console at http://localhost:9001 using the credentials in `.env`.

![RustFS console showing the car colors, car models, and cars folders in the spark bucket](docs/images/rustfs_ui.png)

### Kafdrop

Use Kafdrop to browse Kafka topics and inspect messages.

![Kafdrop cluster overview showing the three Kafka topics](docs/images/kafdrop_ui_main.png)

![Kafdrop showing an expanded message from the samples-enriched topic](docs/images/kafdrop_ui_sensors_enriched.png)

### Spark UI

Use the Spark UI to inspect jobs, streaming batches, and query plans.

## Default connections

| Service                   | From your computer        | From containers                |
| ------------------------- | ------------------------- | ------------------------------ |
| Kafka                     | `localhost:9092`          | `kafka:19092`                  |
| Kafdrop                   | `http://localhost:9003`   | `http://kafdrop:9000`          |
| RustFS S3                 | `http://localhost:9000`   | `http://rustfs:9000`           |
| Hive Metastore (optional) | `thrift://localhost:9083` | `thrift://hive-metastore:9083` |

The host port defaults come from [`.env.example`](.env.example). To change a port,
edit `.env` and rerun the Compose startup command for your stack. The `spark`
bucket is created automatically.
The Compose stack is for local development. Published ports bind to `127.0.0.1`,
and Kafka uses plaintext.

See [support and troubleshooting](docs/SUPPORT.md) for missing-bucket errors and creation steps.

## Linting and type checking

In the [dev container](#vs-code-dev-container), use `/opt/venv/bin/python` as the
interpreter and notebook kernel. Pylance provides autocomplete and hover
documentation. Ruff formats, sorts imports, and removes unused imports on save.
Pylint handles general linting.

Run the checks from the container terminal.

```bash
uv run --locked ruff format --check src docker
uv run --locked pylint 'src/**/*.py' 'docker/*.py'
uv run --locked pyright
```

## Docker images

`docker compose up -d --build` builds `pyspark-dev` with JupyterLab and the
development tools used in the local setup.

### Docker Desktop resources

I used these Docker Desktop resource settings on my computer:

- CPUs - 8
- Memory - 16 GiB
- Swap - 4 GiB
- Disk usage limit - 521.4 GiB
