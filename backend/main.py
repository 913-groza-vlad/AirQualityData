import os, json, time, asyncio, threading
from datetime import timedelta
from typing import Dict, Any, Set, List

import pandas as pd
import joblib
import logging
import pyarrow.fs
import requests


from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from cassandra.cluster import Cluster

from train_pollutants import walk_forward_forecast

# ------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = "airquality"
TABLE_LATEST = "sensor_latest"

HDFS_HOST = os.getenv("HDFS_HOST", "namenode")
HDFS_PORT = int(os.getenv("HDFS_PORT", "9000"))
HDFS_ROOT = os.getenv("HDFS_ROOT", "/data/pollutants")

MODEL_DIR = "./models"

EXCEL_DATA_DIR = "./data_files"

POLL_INTERVAL_SECONDS = 3.0

POLLUTANTS = {
    6001: {"code": "PM2.5", "unit": "µg/m³", "hdfs_name": "pm2-5"},
    5:    {"code": "PM10",  "unit": "µg/m³", "hdfs_name": "pm10"},
    8:    {"code": "NO2",   "unit": "µg/m³", "hdfs_name": "no2"},
    7:    {"code": "O3",    "unit": "µg/m³", "hdfs_name": "o3"},
    10:   {"code": "CO",    "unit": "mg/m³",  "hdfs_name": "co"},
}

# ------------------------------------------------------------
# LOGGER
# ------------------------------------------------------------

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("backend.pred")

# ------------------------------------------------------------
# FASTAPI
# ------------------------------------------------------------

app = FastAPI(title="Air Quality Backend (HDFS+Live)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ------------------------------------------------------------
# CASSANDRA (Live Only)
# ------------------------------------------------------------

cassandra_session = None

def connect_cassandra():
    global cassandra_session
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    cassandra_session = cluster.connect(CASSANDRA_KEYSPACE)
    logger.info("Connected to Cassandra")

def fetch_latest():
    rows = cassandra_session.execute(f"SELECT * FROM {TABLE_LATEST};")
    snap = {}
    for r in rows:
        snap[str(r.pollutant_id)] = {
            "samplingpoint": r.samplingpoint,
            "pollutant_id": r.pollutant_id,
            "pollutant_name": r.pollutant_name,
            "value": float(r.value),
            "unit": r.unit,
            "result_time": r.result_time.isoformat(),
        }
    return snap

# ------------------------------------------------------------
# WEBSOCKET (Live)
# ------------------------------------------------------------

connected_clients: Set[WebSocket] = set()
latest_snapshot: Dict[str, Dict[str, Any]] = {}
event_loop = None

def build_ws_payload():
    return json.dumps({"type": "snapshot", "data": list(latest_snapshot.values())})

async def send_to_all():
    payload = build_ws_payload()
    for ws in list(connected_clients):
        try:
            await ws.send_text(payload)
        except Exception:
            connected_clients.discard(ws)

def poll_loop():
    global latest_snapshot
    while True:
        snap = fetch_latest()
        if snap != latest_snapshot:
            latest_snapshot = snap
            asyncio.run_coroutine_threadsafe(send_to_all(), event_loop)
        time.sleep(POLL_INTERVAL_SECONDS)

@app.websocket("/ws/live")
async def ws_live(ws: WebSocket):
    await ws.accept()
    connected_clients.add(ws)
    if latest_snapshot:
        await ws.send_text(build_ws_payload())
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        connected_clients.discard(ws)

# ------------------------------------------------------------
# REST MODELS
# ------------------------------------------------------------

class PredictRequest(BaseModel):
    samplingpoint: str
    pollutant_id: int
    hours: int = 168

# ------------------------------------------------------------
# HELPERS — HDFS READ
# ------------------------------------------------------------

def read_hdfs_parquet(pollutant_key: int) -> pd.DataFrame:
    """
    Read all Parquet for a given pollutant ID from HDFS.
    """
    if pollutant_key not in POLLUTANTS:
        raise HTTPException(status_code=400, detail="Unknown pollutant_id")

    name = POLLUTANTS[pollutant_key]["hdfs_name"]
    pattern = f"{HDFS_ROOT}/{name}/*.parquet"

    hdfs = pyarrow.fs.HadoopFileSystem(HDFS_HOST, port=HDFS_PORT)
    dataset = pyarrow.parquet.ParquetDataset(pattern, filesystem=hdfs)
    df = dataset.read().to_pandas()
    return df

def load_excel_history(pollutant_code: str) -> pd.DataFrame:
    """
    Reads all xlsx files for a pollutant and concatenates them.
    """
    files = []
    code_lower = pollutant_code.lower().replace(".", "")
    for fname in os.listdir(EXCEL_DATA_DIR):
        if fname.lower().startswith(code_lower) and fname.lower().endswith(".xlsx"):
            files.append(os.path.join(EXCEL_DATA_DIR, fname))

    if not files:
        raise FileNotFoundError(f"No Excel files found for pollutant: {pollutant_code}")

    dfs = []
    for f in files:
        df = pd.read_excel(f)
        dfs.append(df)

    full = pd.concat(dfs, ignore_index=True)

    # Ensure 'Start' is datetime, rename for consistency
    full["Start"] = pd.to_datetime(full["Start"])
    full.set_index("Start", inplace=True)
    return full

# ------------------------------------------------------------
# REST ENDPOINTS
# ------------------------------------------------------------

@app.get("/api/pollutants")
def list_pollutants():
    return POLLUTANTS

@app.get("/api/live")
def api_live(samplingpoint: str):
    rows = cassandra_session.execute(
        f"SELECT * FROM {TABLE_LATEST} WHERE samplingpoint=%s",
        (samplingpoint,)
    )
    return [r._asdict() for r in rows]

@app.get("/api/history")
def api_history(samplingpoint: str, pollutant_id: int):
    try:
        df = read_hdfs_parquet(pollutant_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    df = df[(df["Samplingpoint"] == samplingpoint) & (df["Pollutant"] == POLLUTANTS[pollutant_id]["code"])]
    df = df.sort_values("Start")

    return df[["Start", "Value"]].rename(columns={"Start":"start_time","Value":"value"}).to_dict(orient="records")


@app.post("/api/predict")
def api_predict(req: PredictRequest):
    logger.info(
        "[api_predict] samplingpoint=%s pollutant_id=%s hours=%s",
        req.samplingpoint, req.pollutant_id, req.hours,
    )

    model_path = os.path.join(MODEL_DIR, f"model_{req.pollutant_id}.joblib")
    if not os.path.exists(model_path):
        logger.error("Model not found at %s", model_path)
        print(f"[api_predict] Model not found at {model_path}", flush=True)
        return {"error": "Model not found"}

    try:
        model = joblib.load(model_path)
        logger.info("Loaded model from %s", model_path)
        print(f"[api_predict] Loaded model from {model_path}", flush=True)
    except Exception as e:
        logger.exception("Failed to load model: %s", e)
        print(f"[api_predict] Failed to load model: {e}", flush=True)
        return {"error": "Failed to load model"}

    # Map pollutant_id to pollutant code
    pollutant_info = POLLUTANTS.get(req.pollutant_id)
    if pollutant_info is None:
        raise HTTPException(status_code=400, detail="Invalid pollutant ID")

    pollutant_code = pollutant_info["code"]
    try:
        df = load_excel_history(pollutant_code)
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

    # Filter by samplingpoint if present in the Excel
    if "Samplingpoint" in df.columns:
        df = df[df["Samplingpoint"] == req.samplingpoint]

    if df.empty:
        raise HTTPException(status_code=404, detail="No data for samplingpoint")

    series = df["Value"].astype(float).sort_index()

    future_index = pd.date_range(
        series.index.max() + timedelta(hours=1),
        periods=req.hours,
        freq="H",
    )

    # Use simple regression or your actual model
    try:
        preds = walk_forward_forecast(model, series, future_index)
    except Exception as e:
        logger.exception("Prediction failed")
        raise HTTPException(status_code=500, detail=f"Prediction error: {e}")

    return {
        "pollutant_id": req.pollutant_id,
        "unit": pollutant_info["unit"],
        "predictions": [
            {"start_time": t.isoformat(), "value": float(v)}
            for t, v in preds.items()
        ]
    }

@app.get("/api/predict/week_all")
def predict_week_all(samplingpoint: str):
    """
    Predict min/max values for the next 7 days for all pollutants.
    """
    result = {}

    for pid, info in POLLUTANTS.items():
        code = info["code"]
        unit = info["unit"]

        try:
            df = load_excel_history(code)
            df = df[df["Samplingpoint"] == samplingpoint]
            if df.empty:
                continue

            series = df["Value"].astype(float).sort_index()
            future_index = pd.date_range(
                series.index.max() + timedelta(hours=1),
                periods=24 * 7,
                freq="H"
            )

            # Use simple mean as baseline model
            last_value = series[-24:].mean()
            preds = pd.Series([last_value] * len(future_index), index=future_index)

            grouped = defaultdict(lambda: {"min": float('inf'), "max": float('-inf')})
            for ts, val in preds.items():
                day = ts.date().isoformat()
                grouped[day]["min"] = min(grouped[day]["min"], val)
                grouped[day]["max"] = max(grouped[day]["max"], val)

            result[pid] = grouped
        except Exception as e:
            logger.warning(f"Prediction for {code} failed: {e}")

    return result


@app.get("/api/predict/day")
def predict_day(samplingpoint: str, date: str):
    """
    Return 24-hour predictions for all pollutants for a specific day.
    """
    target_day = pd.to_datetime(date).date()
    out = {}

    for pid, info in POLLUTANTS.items():
        code = info["code"]

        try:
            df = load_excel_history(code)
            df = df[df["Samplingpoint"] == samplingpoint]
            if df.empty:
                continue

            series = df["Value"].astype(float).sort_index()
            future_index = pd.date_range(
                series.index.max() + timedelta(hours=1),
                periods=24,
                freq="H"
            )

            preds = pd.Series([series[-24:].mean()] * 24, index=future_index)

            filtered = [
                {"hour": ts.hour, "value": float(v)}
                for ts, v in preds.items()
                if ts.date() == target_day
            ]

            if filtered:
                out[pid] = filtered
        except Exception as e:
            logger.warning(f"Day prediction failed for {code}: {e}")

    return out

# ------------------------------------------------------------
# LIFECYCLE
# ------------------------------------------------------------

@app.on_event("startup")
async def startup():
    global event_loop
    connect_cassandra()
    event_loop = asyncio.get_running_loop()
    threading.Thread(target=poll_loop, daemon=True).start()

@app.on_event("shutdown")
async def shutdown():
    pass