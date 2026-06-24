# Airflow Market Volume Mini-Project with HDFS

This project combines the Airflow Docker setup with the `marketvol` DAG and an HDFS NameNode/DataNode service.

The DAG follows the mini-project requirement strictly:

- `t1` downloads daily one-minute `AAPL` market data.
- `t2` downloads daily one-minute `TSLA` market data.
- `t3` saves the `AAPL` dataset as CSV and loads it into HDFS.
- `t4` saves the `TSLA` dataset as CSV and loads it into HDFS.
- `t5` runs a custom query after both HDFS loads complete.
- Airflow uses `CeleryExecutor` with Redis and PostgreSQL.

`t1` and `t2` can run in parallel. `t3` and `t4` can also run in parallel. `t5` waits until both `t3` and `t4` finish.

## DAG flow

```text
t0_initialize_temp_directory
        |
        +----------------------+
        |                      |
        v                      v
t1_download_aapl        t2_download_tsla
        |                      |
        v                      v
t3_save_aapl_csv_to_hdfs t4_save_tsla_csv_to_hdfs
        |                      |
        +----------+-----------+
                   |
                   v
          t5_query_stock_data
```

## What is included

- Apache Airflow running with `CeleryExecutor`
- PostgreSQL for Airflow metadata
- Redis for Celery task messaging
- HDFS NameNode and DataNode
- `dags/marketvol.py`
- Python dependencies: `yfinance`, `pandas`, `requests`

## Output location

Final project output is written to HDFS only.

For a DAG run date like `2026-06-24`, files are written to:

```text
/marketvol/2026-06-24/AAPL.csv
/marketvol/2026-06-24/TSLA.csv
/marketvol/2026-06-24/marketvol_summary.csv
```

The DAG uses `/tmp/data/<date>/` only as temporary task handoff storage inside the Airflow worker container.

## How the DAG writes to HDFS

The HDFS logic is in `dags/marketvol.py`.

Main functions:

```python
create_hdfs_directory(hdfs_dir)
upload_text_to_hdfs(csv_text, hdfs_file)
read_hdfs_file(hdfs_file)
save_csv_and_upload_to_hdfs(symbol, data_file, ds)
run_stock_query(aapl_hdfs_file, tsla_hdfs_file, ds)
```

The DAG uses WebHDFS through this internal Docker URL:

```text
http://namenode:9870/webhdfs/v1
```

## Start the project

From the project root folder:

```bash
docker compose build
docker compose up airflow-init
docker compose up
```

Open Airflow:

```text
http://localhost:8080
```

Default login:

```text
username: airflow
password: airflow
```

Open HDFS NameNode UI:

```text
http://localhost:9870
```

## Run the DAG manually

In Airflow UI:

1. Open the `marketvol` DAG.
2. Unpause the DAG.
3. Click **Trigger DAG**.

Or from command line:

```bash
docker compose exec airflow-apiserver airflow dags trigger marketvol
```

## Verify HDFS output

List the generated files:

```bash
docker compose exec namenode hdfs dfs -ls -R /marketvol
```

View the first few rows of AAPL data:

```bash
docker compose exec namenode hdfs dfs -cat /marketvol/2026-06-24/AAPL.csv | head
```

View the summary:

```bash
docker compose exec namenode hdfs dfs -cat /marketvol/2026-06-24/marketvol_summary.csv
```

You can also browse HDFS in your browser:

```text
http://localhost:9870
```

Then go to:

```text
Utilities -> Browse the file system -> /marketvol
```

## CeleryExecutor setup

CeleryExecutor is configured in `docker-compose.yaml`:

```yaml
AIRFLOW__CORE__EXECUTOR: CeleryExecutor
AIRFLOW__CELERY__BROKER_URL: redis://:@redis:6379/0
AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql+psycopg2://airflow:airflow@postgres/airflow
```

The worker service runs the tasks:

```yaml
airflow-worker:
  command: celery worker
```

## Validation Guide

The complete end-to-end validation process for this project, including Docker setup, Airflow execution, HDFS verification, and Hadoop UI validation, is documented separately.

The guide includes:

- Building the Docker images
- Initializing the Airflow environment
- Starting all project services
- Verifying the `marketvol` DAG in the Airflow UI
- Manually triggering the DAG from the Airflow CLI
- Validating successful DAG execution
- Verifying generated files in HDFS using the command line
- Viewing the generated summary file stored in HDFS
- Validating the generated files using the Hadoop NameNode Web UI
- Screenshots for every validation step

📄 **Validation Documentation**

See the complete guide here:

```text
validation/doc/
└── README.md
```

or simply navigate to:

```text
validation/doc/README.md
```

All screenshots referenced by the guide are located in:

```text
validation/doc/images/
```

This documentation serves as evidence that the pipeline was successfully built, executed, and validated end-to-end.

