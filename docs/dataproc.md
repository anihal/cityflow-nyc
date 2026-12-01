# Running CityFlow on NYU Dataproc

Batch Spark jobs run on the shared NYU Dataproc cluster. The only access path is SSH to the master node through IAP.

## Cluster facts

| Item | Value |
|------|-------|
| Master host | `nyu-dataproc-m` |
| Zone | `us-central1-f` |
| Access | `gcloud compute ssh` / `gcloud compute scp` with `--tunnel-through-iap` |
| Dataproc jobs API | Permission denied. Do not use `gcloud dataproc jobs submit`. |
| GCS buckets | Permission denied. Do not use `gs://` paths. |
| Remote user | `na4132_nyu_edu` (OS Login name of the NYU account) |
| HDFS home | `/user/na4132_nyu_edu` (quota: 500 GB space, 300K files) |
| Lake root | `hdfs:///user/na4132_nyu_edu/cityflow` |
| Remote work dir | `~/cityflow` on the master |
| Image | Dataproc 2.3: Spark 3.5.3, Scala 2.12, Java 11 |
| Python | `/usr/bin/python3` 3.11.2 (no pyarrow); conda `/opt/conda/default/bin/python` 3.11.14 |
| YARN | 2 workers. The cluster is shared: use YARN mode and 8 executors or fewer. |
| Internet | The master can reach the TLC CloudFront host. |

Manual SSH:

```bash
gcloud compute ssh nyu-dataproc-m --zone=us-central1-f --tunnel-through-iap --quiet --command='hostname'
```

## Settings

Every script sources `scripts/dataproc/env.sh`. Set these environment variables to use another account or cluster.

| Variable | Default |
|----------|---------|
| `CITYFLOW_DATAPROC_HOST` | `nyu-dataproc-m` |
| `CITYFLOW_DATAPROC_ZONE` | `us-central1-f` |
| `CITYFLOW_DATAPROC_USER` | `na4132_nyu_edu` |
| `CITYFLOW_DATAPROC_LAKE` | `hdfs:///user/${CITYFLOW_DATAPROC_USER}/cityflow` |
| `CITYFLOW_DATAPROC_WORKDIR` | `cityflow` (relative to the remote home) |
| `CITYFLOW_TLC_BASE_URL` | `https://d37ci6vzurychx.cloudfront.net` |
| `CITYFLOW_SPARK_ARGS` | `--conf spark.dynamicAllocation.maxExecutors=8 --executor-memory 4g --executor-cores 2` |

Example for a teammate:

```bash
export CITYFLOW_DATAPROC_USER=ab1234_nyu_edu
```

The SSH user comes from the active `gcloud` account (OS Login). `CITYFLOW_DATAPROC_USER` only sets the HDFS paths.

## Scripts

### Package

```bash
scripts/dataproc/package.sh
```

Builds `dist/cityflow.zip` from `src/cityflow`. `submit.sh` runs it for you.

### Stage raw data

```bash
scripts/dataproc/stage_raw.sh <service> <YYYY-MM> [<YYYY-MM>]
scripts/dataproc/stage_raw.sh green 2024-01
scripts/dataproc/stage_raw.sh yellow 2024-01 2025-06
```

- Runs on the master: `curl` each TLC file to a temp dir, then `hdfs dfs -put -f` to `<lake>/raw/tlc/<service>/`.
- Skips files that already exist in HDFS.
- Also stages `taxi_zone_lookup.csv` to `<lake>/raw/zones/`.
- Deletes each local temp file after the put.
- `<service>` is one of `yellow`, `green`, `fhv`, `fhvhv` (see `TLC_SERVICES` in `src/cityflow/config.py`).
- Exits non-zero if a download fails.

### Submit a job

```bash
scripts/dataproc/submit.sh <module> [args...]
scripts/dataproc/submit.sh cityflow.batch.smoke --service green --year 2024 --month 1
```

1. Builds `dist/cityflow.zip`.
2. Copies `cityflow.zip` and `scripts/dataproc/run.py` to `~/cityflow` on the master.
3. Runs `spark-submit --master yarn --deploy-mode client --py-files cityflow.zip run.py <module> [args...]` with `CITYFLOW_LAKE_URI` set to the lake root.

`run.py` imports `<module>` and calls `main(sys.argv[2:])`. Every job needs a `main(argv)` function. Driver logs stream back to your terminal. The script exits non-zero when the job fails.

### Check the lake

```bash
gcloud compute ssh nyu-dataproc-m --zone=us-central1-f --tunnel-through-iap --quiet \
  --command='hdfs dfs -ls -R /user/na4132_nyu_edu/cityflow'
```

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Reauthentication required`, `invalid_grant`, or `There was a problem refreshing your current auth tokens` | Run `gcloud auth login`, then retry. |
| `To increase the performance of the tunnel, consider installing NumPy` | Ignore it. It is a warning. |
| `Permission denied` on `gcloud dataproc jobs submit` or `gs://` | Expected. Use the SSH scripts and HDFS. |
| `ModuleNotFoundError: cityflow` | Make sure `submit.sh` copied `cityflow.zip` (look at the `scp` output). |
| `ModuleNotFoundError: pyarrow` | Do not use pandas UDFs or `toPandas()` with Arrow. The cluster has no pyarrow, and we do not install packages on it. |
| Job waits in `ACCEPTED` state | The shared cluster is busy. Wait, or lower `spark.dynamicAllocation.maxExecutors` in `CITYFLOW_SPARK_ARGS`. |
| `Path does not exist` in a job | Run `stage_raw.sh` for that service and month first. |
