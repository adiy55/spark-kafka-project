# Support and troubleshooting

## How do I sign in to JupyterLab?

JupyterLab generates a login token when it starts. From the repository root,
run:

```bash
docker compose logs pyspark
```

Copy the value after `?token=` in the latest JupyterLab startup URL. Open
[JupyterLab](http://localhost:8888), or use the `JUPYTER_PORT` set in `.env`, and
paste the token into the **Password or token** field.

You can also run notebooks directly in VS Code. Use **Dev Containers: Reopen in
Container** and select `/opt/venv/bin/python` as the notebook kernel. [VS Code setup](../README.md#vs-code)

## Hive tables are missing in JupyterLab

Base Compose starts Spark with an in-memory catalog. If you run
`hive-dimensions` in that setup, the table entries disappear when the command
exits.

Start the stack with both Compose files, then register the existing Parquet
files. If the files are missing, run `bash scripts/run.sh dimensions` before
`hive-dimensions`.

```bash
docker compose -f docker-compose.yaml -f compose.hive.yaml up -d --build
bash scripts/run.sh hive-dimensions
```

In a new notebook session, `spark.conf.get("spark.sql.catalogImplementation")`
should return `hive`. You can then query `default.cars` from that session.

For Hive notebooks in VS Code, start the stack with the override shown above,
then use **Dev Containers: Attach to Running Container...** to select the
running `pyspark` container and open `/workspace`. [VS Code container attachment](https://code.visualstudio.com/docs/devcontainers/attach-container)

## `NoSuchBucket`: The specified bucket does not exist

For `s3a://spark/data/dims`, the bucket is `spark`. Create it using either option:

### Option 1: RustFS console

1. Open [RustFS Console](http://localhost:9001) (or your configured console port).
2. Sign in with `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` from `.env`.
3. Create a bucket named `spark`.

### Option 2: Rerun initialization

From the project root on your computer:

```bash
docker compose run --rm storage-init
```

This creates the bucket specified by `storage-init.environment.S3_BUCKET` in
`docker-compose.yaml` (currently `spark`) if it is missing.

Ensure `.env` contains:

```dotenv
DIMENSIONS_S3_PATH=s3a://spark/data/dims
```

Then rerun:

```bash
bash scripts/run.sh dimensions
```

Then run the processing apps in separate terminals as shown in the
[README setup instructions](../README.md#setup).

Spark creates the paths inside the bucket when writing; no image rebuild is needed.

## After changing runtime versions

Rebuild after changing Python, Spark, connector JARs, or Spark configuration.

```bash
docker compose up -d --build pyspark
```

For the Hive-enabled stack, use the [Hive startup command](../README.md#setup).
The first Hive query resolves matching client JARs. Later starts reuse the
`spark-ivy` volume. Python source edits use the project mount and need no rebuild.
