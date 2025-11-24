from pyspark.sql import SparkSession

# Build a Spark session and point it to the HDFS namenode
spark = (SparkSession.builder
         .appName("HDFS-Preview-Data")
         .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
         .getOrCreate())


# Choose your HDFS file path
pollutant = "pm2-5"
hdfs_path = f"/data/pollutants/{pollutant}/data.parquet"


# Read file based on its type
if hdfs_path.endswith(".csv"):
    df = spark.read.csv(hdfs_path, header=True, inferSchema=True)
else:
    df = spark.read.parquet(hdfs_path)

# Print schema
df.printSchema()

# Print total rows
total_rows = df.count()
print(f"\nTotal rows in {hdfs_path}: {total_rows}\n")

# Show top rows
print("\n=== Top rows from", hdfs_path, "===\n")
df.show(10, truncate=False)

spark.stop()
