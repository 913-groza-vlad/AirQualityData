# Air Quality — Local Data Pipeline (HDFS + Spark + Parquet)

A compact guide to run the local data pipeline using Docker, HDFS and Spark, and to inspect the stored Parquet data.

## Prerequisites

- Docker Desktop installed and running.
- Sufficient disk space for HDFS and container images.
- (Optional) `python3` and `spark-submit` on your host if you plan to run jobs locally instead of inside the container.

## Quick start (local)

From the repository root (where `docker-compose.yml` lives):

```sh
# pull images (optional but recommended)
docker compose pull

# start services in background
docker compose up -d

# list running containers
docker compose ps
```

To stop/restart the whole stack:

```sh
docker compose down
docker compose up -d
```

## Verify containers and services

You should see at least the following containers running (names may vary depending on your `docker-compose.yml`):

- `namenode` — HDFS master
- `datanode` — HDFS worker
- `spark` — Spark runtime (used to run PySpark jobs)
- optionally: `cassandra`, `kafka`, etc.

If a container fails to start, inspect its logs:

```sh
docker compose logs <service-name>
# or
docker logs <container-id-or-name>
```

## Access the Hadoop Web UI

Open your browser:

- Hadoop NameNode UI: http://localhost:9870/

From the UI: Utilities → Browse the file system to see directories and uploaded files.

## Run the Python / Spark jobs

Recommended: run these from inside the `spark` container so they use the right Spark and HDFS configuration.

Enter the Spark container as root:

```sh
docker exec -u 0 -it spark bash
```

Inside the container you can run:

- Read data from HDFS (prints a sample):

```sh
python3 /opt/spark/jobs/hdfs_read_data.py
```

- Upload local job-data files to HDFS:

```sh
python3 /opt/spark/jobs/hdfs_add_data_files.py
```

Notes:
- The scripts expect HDFS at `hdfs://namenode:9000` (configured in the project). Adjust if your compose uses a different hostname/port.
- The upload script reads files from `/opt/spark/jobs/data/` inside the container and writes them to `/data/pollutants/` in HDFS.

## Verify data in HDFS

From your host (exec into Namenode) or from the container:

```sh
docker exec -it namenode bash
hdfs dfs -ls /data/pollutants/
hdfs dfs -ls /data/pollutants/pm2-5/
```

Or via the Hadoop Web UI at http://localhost:9870/ → Browse the file system → `/data/pollutants/`.

## Troubleshooting

- Error pulling or running a specific image:
  - Check the image tag in `docker-compose.yml`. Some image tags are not available (manifest unknown). If you see errors like `manifest for bitnami/spark:3.5 not found: manifest unknown`, change the image tag to an available one (for example, `bitnami/spark:3.4.1` or `bitnami/spark:3.4`).

- Container fails to start:
  - Inspect logs: `docker compose logs <service>` and fix configuration or resources.

- Permission issues inside containers:
  - Run commands as root inside the container: `docker exec -u 0 -it <container> bash`.

- Missing Python/Spark dependencies:
  - Install inside the container (for development) or update the container image to include them. For example: `pip install pyspark` if running Python scripts that require it.

- Reset HDFS data (development only):
  - Stop containers and remove the local `hdfs/` directory, then start the stack again.

## Cassandra setup (create keyspace + tables)

- Copy the schema file into the Cassandra container

From your host (project root):

```bash
docker cp /mnt/data/schema.cql cassandra:/tmp/schema.cql
```

If your Cassandra container name is not cassandra, run `docker ps` and use the correct container name.

- Execute the schema inside Cassandra
```bash
docker exec -it cassandra cqlsh -f /tmp/schema.cql
```

- Verify tables exist
```bash
docker exec -it cassandra cqlsh
```

Then run:
```sql
DESCRIBE KEYSPACES;
USE airquality;
DESCRIBE TABLES;
SELECT * FROM sensor_latest LIMIT 5;
```

## Kafka setup (create the topic)

- Enter the Kafka container
```bash
docker compose exec kafka bash
```

- Create the topic used by your pipeline:
```bash
kafka-topics --create --topic aq.airquality.raw --partitions 3 --replication-factor 1 --if-not-exists --bootstrap-server localhost:9092
```

## Start the Spark streaming job (Kafka → Cassandra)

- Open a terminal and enter the Spark container as root:
```bash
docker exec -u 0 -it spark bash
```

- Add spark-submit to PATH (if not already present)
```bash
export SPARK_HOME=/opt/spark
export PATH=$SPARK_HOME/bin:$PATH
```

- Confirm spark-submit exists:
```bash
which spark-submit
spark-submit --version
```

- Start the streaming job:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/spark/jobs/stream_kafka_to_db.py
```

## Run the simulator

```bash
python3 /opt/spark/jobs/simulate_air_quality_stream.py
```




