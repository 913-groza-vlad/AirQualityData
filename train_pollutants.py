import argparse
import math
from pathlib import Path

import numpy as np
import pandas as pd
from joblib import dump
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import Ridge
from sklearn.ensemble import HistGradientBoostingRegressor
from pyspark.sql import SparkSession


def read_hdfs_csvs_to_pandas(hdfs_paths, fs_default="hdfs://namenode:9000") -> pd.DataFrame:
    """
    Read one or many CSV files from HDFS into a Spark DataFrame, then convert to Pandas.
    hdfs_paths can be:
      - absolute HDFS paths like /data/pollutants/o3/data.csv
      - or full URIs like hdfs://namenode:9000/data/pollutants/o3/data.csv
    """
    spark = (
        SparkSession.builder
        .appName("Train-Pollutants-From-HDFS")
        .config("spark.hadoop.fs.defaultFS", fs_default)
        .getOrCreate()
    )

    # Normalize to full HDFS URIs
    norm_paths = []
    for p in hdfs_paths:
        p = str(p)
        if p.startswith("hdfs://"):
            norm_paths.append(p)
        else:
            # treat as HDFS absolute path
            norm_paths.append(f"{fs_default}{p if p.startswith('/') else '/' + p}")

    sdf = (spark.read
           .option("header", True)
           .option("inferSchema", True)
           .csv(norm_paths))

    pdf = sdf.toPandas()
    spark.stop()
    return pdf


def read_any(path: str) -> pd.DataFrame:
    path_l = path.lower()
    if path_l.endswith(".csv"):
        return pd.read_csv(path)
    if path_l.endswith(".xlsx") or path_l.endswith(".xls"):
        return pd.read_excel(path)
    raise ValueError(f"Unsupported file type: {path}")


def add_time_features(df: pd.DataFrame, ts_col: str) -> pd.DataFrame:
    ts = df[ts_col]
    df["hour"] = ts.dt.hour
    df["dow"] = ts.dt.dayofweek
    df["month"] = ts.dt.month
    df["dayofyear"] = ts.dt.dayofyear

    # cyclic encodings (helpful for seasonality)
    df["hour_sin"] = np.sin(2 * np.pi * df["hour"] / 24)
    df["hour_cos"] = np.cos(2 * np.pi * df["hour"] / 24)
    df["doy_sin"] = np.sin(2 * np.pi * df["dayofyear"] / 365.25)
    df["doy_cos"] = np.cos(2 * np.pi * df["dayofyear"] / 365.25)
    return df


def make_supervised(
    series: pd.Series,
    lags=(1, 2, 3, 24, 48, 72, 168),
    rolls=(24, 168),
) -> pd.DataFrame:
    """
    series index = datetime, values = pollutant Value
    returns dataframe with features + target
    """
    df = pd.DataFrame({"Value": series})
    df = df.dropna()
    df["Start"] = df.index
    df = add_time_features(df, "Start")

    for lag in lags:
        df[f"lag_{lag}"] = df["Value"].shift(lag)

    for w in rolls:
        # shift(1) so we don't use current value to predict itself
        df[f"roll_mean_{w}"] = df["Value"].shift(1).rolling(w).mean()
        df[f"roll_std_{w}"] = df["Value"].shift(1).rolling(w).std()

    # drop rows where any feature is NaN (early rows)
    feature_cols = [c for c in df.columns if c not in ("Value", "Start")]
    df = df.dropna(subset=feature_cols + ["Value"])
    return df


def build_model(model_name: str):
    if model_name == "ridge":
        return Pipeline(
            [
                ("scaler", StandardScaler()),
                ("model", Ridge(alpha=1.0, random_state=42)),
            ]
        )
    if model_name == "hgb":
        return HistGradientBoostingRegressor(
            random_state=42,
            max_depth=6,
            learning_rate=0.05,
            max_iter=300,
        )
    raise ValueError("model must be one of: ridge, hgb")


def walk_forward_forecast(model, history: pd.Series, future_index: pd.DatetimeIndex,
                          lags=(1,2,3,24,48,72,168), rolls=(24,168)) -> pd.Series:
    """
    Predict future one step at a time so lag features use previous predictions too.
    """
    y = history.copy()

    preds = []
    for t in future_index:
        row = pd.DataFrame(index=[t])
        row["Start"] = [t]
        row = add_time_features(row, "Start")

        # lag features
        for lag in lags:
            row[f"lag_{lag}"] = y.get(t - pd.Timedelta(hours=lag), np.nan)

        # rolling features (use last w hours ending at t-1)
        for w in rolls:
            window = y.loc[(t - pd.Timedelta(hours=w)):(t - pd.Timedelta(hours=1))]
            row[f"roll_mean_{w}"] = window.mean() if len(window) else np.nan
            row[f"roll_std_{w}"] = window.std() if len(window) else np.nan

        feature_cols = [c for c in row.columns if c != "Start"]
        if row[feature_cols].isna().any(axis=None):
            # if you hit this, increase history coverage or reduce lags/rolls
            raise RuntimeError(f"Not enough history to compute features at {t}")

        X = row[feature_cols]
        yhat = float(model.predict(X)[0])
        preds.append(yhat)

        y.loc[t] = yhat

    return pd.Series(preds, index=future_index, name="PredictedValue")


def main():
    ap = argparse.ArgumentParser()
    # ap.add_argument("--files", nargs="+", required=True, help="Paths to 2023/2024/2025 files (csv or xlsx).")
    ap.add_argument("--hdfs_paths", nargs="+", required=True, help="HDFS CSV paths (absolute like /data/... or hdfs://...).")
    ap.add_argument("--fs_default", default="hdfs://namenode:9000", help="HDFS defaultFS URI.")
    ap.add_argument("--pollutant", default=None, help="Optional filter for Pollutant column (e.g., CO).")
    ap.add_argument("--time_col", default="Start")
    ap.add_argument("--target_col", default="Value")
    ap.add_argument("--freq", default="h", help="Resample frequency: h (hourly) or D (daily), etc.")
    ap.add_argument("--model", default="hgb", choices=["ridge", "hgb"])
    ap.add_argument("--out", default="predictions_2026.csv")
    ap.add_argument("--model_out", default="model.joblib")
    args = ap.parse_args()

    # Load & concat
    # frames = []
    # for f in args.files:
    #     df = read_any(f)
    #     frames.append(df)
    # df = pd.concat(frames, ignore_index=True)

    df = read_hdfs_csvs_to_pandas(args.hdfs_paths, fs_default=args.fs_default)

    # Basic checks
    needed = {args.time_col, args.target_col}
    missing = needed - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns in input: {missing}. Found: {list(df.columns)}")

    # Optional pollutant filter
    if args.pollutant is not None and "Pollutant" in df.columns:
        df = df[df["Pollutant"].astype(str).str.upper() == args.pollutant.upper()].copy()

    # Parse time, sort, set index
    df[args.time_col] = pd.to_datetime(df[args.time_col], errors="coerce")
    df = df.dropna(subset=[args.time_col])
    df = df.sort_values(args.time_col)

    # Keep only time + target
    df = df[[args.time_col, args.target_col]].copy()
    df[args.target_col] = pd.to_numeric(df[args.target_col], errors="coerce")
    df = df.dropna(subset=[args.target_col])

    df = df.drop_duplicates(subset=[args.time_col], keep="last").set_index(args.time_col)
    df.index.name = "Start"

    # Regularize timeline (fill missing timestamps)
    full_idx = pd.date_range(df.index.min(), df.index.max(), freq=args.freq)
    df = df.reindex(full_idx)
    # fill small gaps (optional): interpolate by time
    df[args.target_col] = df[args.target_col].interpolate(method="time", limit=6)

    series = df[args.target_col]

    supervised = make_supervised(series)
    feature_cols = [c for c in supervised.columns if c not in ("Value", "Start")]

    # Validation split: last 90 days (if hourly, that's 2160 rows/day*?; still ok)
    val_start = supervised["Start"].max() - pd.Timedelta(days=90)
    train_df = supervised[supervised["Start"] < val_start]
    val_df = supervised[supervised["Start"] >= val_start]

    X_train, y_train = train_df[feature_cols], train_df["Value"]
    X_val, y_val = val_df[feature_cols], val_df["Value"]

    model = build_model(args.model)
    model.fit(X_train, y_train)

    pred = model.predict(X_val)
    mae = mean_absolute_error(y_val, pred)
    rmse = math.sqrt(mean_squared_error(y_val, pred))
    print(f"[VAL] MAE={mae:.4f} RMSE={rmse:.4f} (n={len(y_val)})")

    # Refit on all data
    model.fit(supervised[feature_cols], supervised["Value"])

   # Forecast 2026 (bridge any gap after the last observation)
start_2026 = pd.Timestamp("2026-01-01 00:00:00")
end_2026 = pd.Timestamp("2026-12-31 23:00:00")  # hourly

history = series.dropna()

# IMPORTANT: start forecasting right after the last available timestamp
forecast_start = history.index.max() + pd.Timedelta(hours=1)

future_idx = pd.date_range(forecast_start, end_2026, freq="h")

forecast_all = walk_forward_forecast(model, history, future_idx)

# keep only 2026 in the output
forecast_2026 = forecast_all.loc[start_2026:end_2026]

out_df = forecast_2026.reset_index().rename(columns={"index": "Start"})
out_df.to_csv(args.out, index=False)
print(f"Saved: {args.out}")
