# Troubleshooting Notes

This file records the main issues we hit while getting CSV data into Kafka and then into the Bronze Delta layer on MinIO.

## Final Working Flow

Use this order for the local pipeline:

1. Start infrastructure:

   ```bash
   docker compose up -d
   ```

2. Create Kafka topics if needed:

   ```bash
   docker exec fraud-kafka kafka-topics --bootstrap-server localhost:9092 --list
   ```

3. Run CSV-to-Kafka producer:

   ```bash
   docker exec fraud-spark-master /opt/spark/bin/spark-submit \
     --master spark://spark-master:7077 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.0.0 \
     /workspace/spark_jobs/csv_to_kafka_job.py
   ```

4. Run Bronze streaming job:

   ```bash
   docker exec fraud-spark-master /opt/spark/bin/spark-submit \
     --master spark://spark-master:7077 \
     --packages io.delta:delta-spark_2.12:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4 \
     /workspace/spark_jobs/bronze_job.py
   ```

## Issues Faced And Fixes

### 1. Infrastructure Was Missing Or Not Running

Symptom:

```text
Could not connect to Kafka
Kafka not ready
Cannot connect to the Docker daemon
```

Cause:

Kafka, Spark, and MinIO were not running at first, and the project did not initially have a complete local Docker stack.

Fix:

Added `docker-compose.yml` with:

- Zookeeper
- Kafka
- Kafka UI
- MinIO
- MinIO bucket initialization
- Spark master
- Spark worker

For this 16 GB laptop, Spark worker was configured with:

```yaml
--cores 3
--memory 6G
```

### 2. Python Import Name Mismatches

Symptom:

Spark jobs would fail before doing actual work because imports did not match real filenames.

Cause:

The code imported names such as:

```python
utils.spark_session
utils.schema_definitions
utils.delta_helpers
```

but the actual files were:

```text
SparkSession.py
schema_definition.py
deltahelpers.py
```

Fix:

Updated runnable jobs to import the existing files:

```python
from utils.SparkSession import get_spark_session
from utils.schema_definition import ...
from utils.deltahelpers import ...
```

### 3. Wrong Or Inflexible Runtime Paths

Symptom:

Spark jobs were looking for data in paths that did not match the local/Docker runtime layout.

Cause:

The producer originally assumed:

```text
/opt/spark_jobs/dataset
```

Fix:

Added environment-variable based paths:

```python
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DATASET_PATH = os.getenv("DATASET_PATH", ...)
```

In Docker, the working path is now:

```text
/workspace/dataset
/workspace/spark_jobs
```

### 4. Spark Could Not Read macOS Bind-Mounted Files

Symptom:

Inside Spark containers, even simple reads failed:

```text
Resource deadlock avoided
```

Examples:

```bash
docker exec fraud-spark-worker head -n 2 /workspace/dataset/customers_raw.csv
```

Cause:

Spark workers were reading CSV files through a macOS bind mount. The files were visible, but Hadoop/Spark file readers failed while reading them.

Fix:

Created `Dockerfile.spark` and changed Spark services to use a local image:

```text
fraud-spark:local
```

The image bakes in:

```text
/workspace/spark_jobs
/workspace/dataset
```

This removed the fragile bind mount for Spark job/data reads.

Important note:

After editing `spark_jobs/` or `dataset/`, rebuild Spark containers:

```bash
docker compose up -d --build --force-recreate spark-master spark-worker
```

### 5. Running Bronze Before Producer Consumed All Spark Resources

Symptom:

CSV-to-Kafka producer showed:

```text
Initial job has not accepted any resources
```

Cause:

Bronze streaming was already running and had taken all available worker cores on the single local Spark worker.

Fix:

For this local single-worker setup:

1. Stop Bronze if it is running.
2. Run CSV-to-Kafka producer.
3. Start Bronze streaming afterward.

Check active Spark processes:

```bash
docker exec fraud-spark-master ps -ef
docker exec fraud-spark-worker ps -ef
```

If an executor is using all cores, another Spark app may have to wait.

### 6. Empty Bronze Files Were Created Before Data Existed

Symptom:

MinIO had Bronze folders and Delta logs, but row counts were zero.

Cause:

Bronze streaming was started before Kafka had messages. Spark created table metadata and checkpoints, but there were no records to ingest.

Fix:

Run producer first, then Bronze.

## Verification Commands

Check Kafka offsets:

```bash
for topic in customers orders returns warehouse-scans support-chats courier-events; do
  total=$(docker exec fraud-kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic "$topic" \
    --time -1 | awk -F: '{sum += $3} END {print sum}')
  echo "$topic: $total"
done
```

Check Bronze files in MinIO:

```bash
docker run --rm \
  --network amazonfrauddetectionpipeline_default \
  --entrypoint /bin/sh \
  minio/mc:RELEASE.2024-05-09T17-04-24Z \
  -c 'mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls --recursive local/fraud-detection/bronze'
```

Check container resource usage:

```bash
docker stats fraud-spark-master fraud-spark-worker fraud-kafka fraud-minio
```

Check Spark UI:

```text
http://localhost:8181
```

## Known Good Producer Result

The CSV-to-Kafka producer successfully sent:

```text
customers          20,089
orders             20,800
returns            20,800
warehouse-scans    40,368
support-chats      21,000
courier-events     20,600
TOTAL             143,657
```

## Lessons For Next Time

- Start services first and verify Kafka is healthy.
- Run producer before long-running streaming consumers on a small local Spark cluster.
- Avoid macOS bind mounts for Spark/Hadoop file reads when they show filesystem errors.
- Use a Docker image for stable Spark runtime files.
- Rebuild the Spark image whenever baked-in code or dataset files change.
- Check Kafka offsets before expecting Bronze rows.
- Distinguish between Bronze metadata files and actual ingested data.
