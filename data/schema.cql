CREATE KEYSPACE IF NOT EXISTS airquality
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE airquality;

-- Full time-series data
CREATE TABLE IF NOT EXISTS sensor_timeseries (
  samplingpoint   text,
  day             date,
  pollutant_id    int,
  start_time      timestamp,
  end_time        timestamp,
  value           double,
  unit            text,
  result_time     timestamp,
  pollutant_name  text,
  PRIMARY KEY ((samplingpoint, day, pollutant_id), start_time)
) WITH CLUSTERING ORDER BY (start_time DESC);

-- Latest value per samplingpoint + pollutant
CREATE TABLE IF NOT EXISTS sensor_latest (
  samplingpoint   text,
  pollutant_id    int,
  start_time      timestamp,
  end_time        timestamp,
  value           double,
  unit            text,
  result_time     timestamp,
  pollutant_name  text,
  PRIMARY KEY ((samplingpoint, pollutant_id))
);
