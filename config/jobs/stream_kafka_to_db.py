from pyspark.sql import SparkSession, Window
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col, to_timestamp, to_date, desc, row_number

# ---------- Spark session ----------

spark = (
    SparkSession.builder
         .appName("AQ-RealTime-Pipeline")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.shuffle.partitions", "12")
         .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
         .getOrCreate()
)

# ---------- Schema matching our JSON messages ----------

schema = StructType([
    StructField("Samplingpoint", StringType(), True),
    StructField("Pollutant", IntegerType(), True),
    StructField("Start_time", StringType(), True),
    StructField("End_time", StringType(), True),
    StructField("Value", DoubleType(), True),
    StructField("Unit", StringType(), True),
    StructField("ResultTime", StringType(), True),
    StructField("Pollutant_name", StringType(), True),
])

# ---------- Read from Kafka ----------

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "aq.airquality.raw")
       .option("startingOffsets", "latest")
       .load())

json_df = raw.select(from_json(col("value").cast("string"), schema).alias("j")).select("j.*")

df = (json_df
      .withColumn("start_time",  to_timestamp("Start_time"))
      .withColumn("end_time",    to_timestamp("End_time"))
      .withColumn("result_time", to_timestamp("ResultTime"))
      .withColumn("day", to_date("start_time"))
      .withColumnRenamed("Pollutant", "pollutant_id")
      .withColumnRenamed("Value", "value")
      .withColumnRenamed("Unit", "unit")
      .withColumnRenamed("Samplingpoint", "samplingpoint")
      .withColumnRenamed("Pollutant_name", "pollutant_name"))

# ---------- Write to Cassandra: full time-series ----------

timeseries_cols = [
    "samplingpoint", "day", "pollutant_id",
    "start_time", "end_time", "value", "unit", "result_time", "pollutant_name"
]

timeseries_q = (df
    .select(*timeseries_cols)
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "airquality")
    .option("table", "sensor_timeseries")
    .option("checkpointLocation", "hdfs://namenode:9000/chk/aq_timeseries")
    .outputMode("append")
    .start())

# ---------- Write to Cassandra: latest per samplingpoint+pollutant ----------

def upsert_latest(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    w = Window.partitionBy("samplingpoint", "pollutant_id").orderBy(desc("start_time"))

    latest = (batch_df
              .withColumn("rn", row_number().over(w))
              .where(col("rn") == 1)
              .drop("rn"))

    (latest.select(
        "samplingpoint", "pollutant_id",
        "start_time", "end_time", "value", "unit", "result_time", "pollutant_name"
     ).write
      .format("org.apache.spark.sql.cassandra")
      .option("keyspace", "airquality")
      .option("table", "sensor_latest")
      .mode("append")      # Cassandra upsert
      .save())

latest_q = (df
    .writeStream
    .foreachBatch(upsert_latest)
    .option("checkpointLocation", "hdfs://namenode:9000/chk/aq_latest")
    .start())

spark.streams.awaitAnyTermination()