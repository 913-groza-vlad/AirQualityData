import sys
import json
import pandas as pd
import joblib

from datetime import timedelta
from pyspark.sql import SparkSession

# ============================================
# Usage: spark-submit predict_from_hdfs.py '<json_request>'
# ============================================

def main(json_req: str):
    req = json.loads(json_req)

    samplingpoint = req["samplingpoint"]
    pollutant_id = int(req["pollutant_id"])
    hours = int(req["hours"])
    model_path = req["model_path"]

    # Map pollutant_id to folder in HDFS
    mapping = {
        6001: "pm2-5",
        5:    "pm10",
        8:    "no2",
        7:    "o3",
        10:   "co"
    }

    if pollutant_id not in mapping:
        raise ValueError(f"Unknown pollutant_id: {pollutant_id}")

    parquet_path = f"hdfs://namenode:9000/data/pollutants/{mapping[pollutant_id]}/*"

    spark = SparkSession.builder \
        .appName("AirQualityPrediction") \
        .getOrCreate()

    # Read HDFS Parquet
    df_spark = spark.read.parquet(parquet_path)
    df = df_spark.toPandas()

    # Filter by sampling point
    df = df[(df["Samplingpoint"] == samplingpoint)]

    if df.empty:
        result = {"error": "no historical data found"}
        print(json.dumps(result))
        return

    # Pandas preprocessing
    df["Start"] = pd.to_datetime(df["Start"])
    df = df.sort_values("Start")
    df.set_index("Start", inplace=True)
    series = df["Value"]

    # Load model
    model = joblib.load(model_path)

    # Generate future index
    future_index = pd.date_range(
        series.index.max() + timedelta(hours=1),
        periods=hours,
        freq="H"
    )

    # Forecast (use your existing ML logic)
    from train_pollutants import walk_forward_forecast
    preds = walk_forward_forecast(model, series, future_index)

    out = {
        "predictions": [
            {"start_time": t.isoformat(), "value": float(v)}
            for t, v in preds.items()
        ]
    }

    print(json.dumps(out))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: spark-submit predict_from_hdfs.py '<json_request>'")
    else:
        main(sys.argv[1])