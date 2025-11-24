from hdfs import InsecureClient

# Connect to WebHDFS
client = InsecureClient('http://namenode:9870', user='root')

pollutants = ['co', 'no2', 'o3', 'pm10', 'pm2-5']

for pollutant in pollutants:
    local_path = f'/opt/spark/jobs/data/{pollutant}_data.parquet'
    hdfs_path  = f'/data/pollutants/{pollutant}/data.parquet'

    client.upload(hdfs_path, local_path, overwrite=True)
    print(f"✅ Uploaded {local_path} → hdfs://namenode:9000{hdfs_path}")
