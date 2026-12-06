# Support and troubleshooting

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

Then run the generator, enrichment, and alert detection in separate terminals
as shown in the [README setup instructions](../README.md#setup).

Spark creates the paths inside the bucket when writing; no image rebuild is needed.

## After changing runtime versions

For an existing Hive 3 installation, follow the README's
[upgrade steps](../README.md#upgrading-from-hive-3) before rebuilding.

Changes to Python, Spark, connector JARs or Spark/Hive configuration need a rebuild:

```bash
docker compose up -d --build pyspark hive-metastore
```

The first Hive query downloads matching client JARs; later starts reuse the
`spark-ivy` volume. Python source edits use the project mount and need no rebuild.
