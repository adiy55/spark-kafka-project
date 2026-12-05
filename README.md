# spark-kafka-project

PySpark 3.5.10 project using Python 3.10, Kafka, RustFS, and Hive Metastore
backed by PostgreSQL. Python dependencies are managed with uv.

## Setup

Requires Docker with Compose.

```bash
cp .env.example .env
# Set credentials and available host ports in .env.
docker compose up -d --build
docker compose logs pyspark
```

Open JupyterLab at http://localhost:8888 using the token from the logs.
Open the RustFS console at http://localhost:9001 using the credentials in `.env`.
Open Kafdrop at http://localhost:9003 to browse Kafka topics and messages.

The project is mounted at `/workspace`. From your computer, sync dependencies
and run the main job inside the running development container with:

```bash
bash scripts/run.sh
```

The script enters the existing `pyspark` container, uses the lockfile, and stops
if dependency synchronization fails. Start the containers first using the setup
command above.

If you are already in the container terminal, run
`uv run --locked python -m spark_kafka_project.main`; uv syncs dependencies before
running the module.

## Connections

| Service | From your computer | From containers |
| --- | --- | --- |
| Kafka | `localhost:9092` | `kafka:19092` |
| Kafdrop | `http://localhost:9003` | `http://kafdrop:9000` |
| RustFS S3 | `http://localhost:9000` | `http://rustfs:9000` |
| Hive Metastore | `thrift://localhost:9083` | `thrift://hive-metastore:9083` |

Host ports can be changed in `.env`. The `spark` bucket is created automatically;
Hive table files are stored under `s3a://spark/warehouse`.

See [troubleshooting](TROUBLESHOOTING.md) for missing-bucket errors and creation steps.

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
target, which excludes notebooks, lint/type-check tools, Node.js, and uv:

```bash
docker build --pull --no-cache -t spark-kafka-project-pyspark:runtime .
docker build --pull --no-cache --platform linux/amd64 --target hive-metastore \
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
