# Troubleshooting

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
bash scripts/run.sh
```

Spark creates the paths inside the bucket when writing; no image rebuild is needed.
