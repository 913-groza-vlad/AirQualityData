import os
import re
import json
import time
import asyncio
import threading
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, Set, List, Tuple
import difflib

import numpy as np
import pandas as pd
import joblib

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from cassandra.cluster import Cluster
from cassandra import OperationTimedOut, Unavailable


# -----------------------------
# CONFIG
# -----------------------------
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "airquality")
TABLE_LATEST = os.getenv("TABLE_LATEST", "sensor_latest")

MODEL_DIR = os.getenv("MODEL_DIR", "./models")
EXCEL_DATA_DIR = os.getenv("EXCEL_DATA_DIR", "./data_files")

POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "3.0"))

# IMPORTANT: keep pollutant_id keys as int in Python; JSON will stringify them automatically.
POLLUTANTS = {
    6001: {"code": "PM2.5", "unit": "µg/m³"},
    5:    {"code": "PM10",  "unit": "µg/m³"},
    8:    {"code": "NO2",   "unit": "µg/m³"},
    7:    {"code": "O3",    "unit": "µg/m³"},
    10:   {"code": "CO",    "unit": "mg/m³"},
}

# Feature config MUST match how the models were trained.
# This matches the walk-forward feature creation you used in train_pollutants.py. :contentReference[oaicite:1]{index=1}
DEFAULT_LAGS = (1, 2, 3, 24, 48, 72, 168)
DEFAULT_ROLLS = (24, 168)
FREQ = "H"

# Interpolation limit for small gaps
INTERP_LIMIT_HOURS = 6

# guardrails
MAX_HOURS = 24 * 366  # ~1 year


# -----------------------------
# LOGGER
# -----------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("backend.pred")


# -----------------------------
# CASSANDRA
# -----------------------------
cassandra_session = None

def connect_cassandra_with_retry(max_wait_seconds: int = 90) -> None:
    """Retry Cassandra connection so you don't get startup race 'errors then works'."""
    global cassandra_session
    deadline = time.time() + max_wait_seconds
    last_err = None

    while time.time() < deadline:
        try:
            cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
            cassandra_session = cluster.connect(CASSANDRA_KEYSPACE)
            logger.info("Connected to Cassandra (%s:%s) keyspace=%s",
                        CASSANDRA_HOST, CASSANDRA_PORT, CASSANDRA_KEYSPACE)
            return
        except (Unavailable, OperationTimedOut, Exception) as e:
            last_err = e
            logger.warning("Cassandra not ready yet: %s. Retrying...", e)
            time.sleep(2.0)

    raise RuntimeError(f"Could not connect to Cassandra within {max_wait_seconds}s: {last_err}")

def fetch_latest_snapshot() -> Dict[str, Dict[str, Any]]:
    if cassandra_session is None:
        return {}
    rows = cassandra_session.execute(f"SELECT * FROM {TABLE_LATEST};")
    snap: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        snap[str(r.pollutant_id)] = {
            "samplingpoint": r.samplingpoint,
            "pollutant_id": int(r.pollutant_id),
            "pollutant_name": r.pollutant_name,
            "value": float(r.value),
            "unit": r.unit,
            "result_time": r.result_time.isoformat() if r.result_time else None,
        }
    return snap


# -----------------------------
# MODEL + DATA CACHES
# -----------------------------
def _norm_token(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(s).lower())

def _detect_column(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    """
    Find the first column whose normalized name matches one of candidates.
    candidates should already be normalized tokens.
    """
    norm_map = {_norm_token(c): c for c in df.columns}
    for want in candidates:
        for norm_name, original in norm_map.items():
            if norm_name == want:
                return original
    return None

def _find_best_sampling_col(df: pd.DataFrame) -> Optional[str]:
    # common variations: Samplingpoint, SamplingPoint, Sampling Point, station, site, location
    candidates = ["samplingpoint", "samplingpointid", "samplingpointname", "station", "site", "location"]
    # exact normalized match first
    for c in df.columns:
        if _norm_token(c) in candidates:
            return c
    # fallback: contains token
    for c in df.columns:
        nc = _norm_token(c)
        if "sampling" in nc and "point" in nc:
            return c
    return None

class ModelStore:
    def __init__(self, model_dir: str):
        self.model_dir = model_dir
        self._models: Dict[int, Any] = {}
        self._lock = threading.RLock()

    def get(self, pollutant_id: int) -> Any:
        with self._lock:
            if pollutant_id in self._models:
                return self._models[pollutant_id]

            path = os.path.join(self.model_dir, f"model_{pollutant_id}.joblib")
            if not os.path.exists(path):
                raise HTTPException(status_code=404, detail=f"Model not found: {path}")

            try:
                model = joblib.load(path)
            except Exception as e:
                # This often happens if training and runtime have incompatible numpy/sklearn versions
                raise HTTPException(
                    status_code=500,
                    detail=f"Failed to load model ({path}). "
                           f"Check numpy/sklearn version compatibility. Error: {e}"
                )

            self._models[pollutant_id] = model
            logger.info("Model cached: pollutant_id=%s path=%s", pollutant_id, path)
            return model

class ExcelHistoryStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self._raw_cache: Dict[str, pd.DataFrame] = {}
        self._lock = threading.RLock()

    def _match_files(self, pollutant_code: str) -> List[str]:
        """
        Robust matching:
        - normalize filename and pollutant_code by removing punctuation
        - works for PM2.5 files like pm2-5_*.xlsx, pm25_*.xlsx, PM2_5_*.xlsx
        """
        target = _norm_token(pollutant_code)  # "PM2.5" -> "pm25"
        out = []
        if not os.path.isdir(self.data_dir):
            return out

        for fname in os.listdir(self.data_dir):
            if not fname.lower().endswith((".xlsx", ".xls")):
                continue
            fn_norm = _norm_token(os.path.splitext(fname)[0])
            # allow both startswith or contains
            if fn_norm.startswith(target) or target in fn_norm:
                out.append(os.path.join(self.data_dir, fname))
        return sorted(out)

    def load_pollutant_df(self, pollutant_code: str) -> pd.DataFrame:
        with self._lock:
            if pollutant_code in self._raw_cache:
                return self._raw_cache[pollutant_code]

            files = self._match_files(pollutant_code)
            if not files:
                raise HTTPException(
                    status_code=404,
                    detail=f"No Excel files found for pollutant '{pollutant_code}' in {self.data_dir}"
                )

            frames = []
            for f in files:
                df = pd.read_excel(f)
                frames.append(df)
            df = pd.concat(frames, ignore_index=True)

            self._raw_cache[pollutant_code] = df
            logger.info("Excel cached: pollutant=%s files=%d rows=%d",
                        pollutant_code, len(files), len(df))
            return df

    def get_series(
            self,
            pollutant_code: str,
            samplingpoint: str,
            *,
            allow_fuzzy: bool = True,
    ) -> Tuple[pd.Series, str]:
        df = self.load_pollutant_df(pollutant_code).copy()

        time_col = _detect_column(df, ["start", "starttime", "time", "datetime"]) or "Start"
        value_col = _detect_column(df, ["value", "val", "concentration", "measurement"]) or "Value"
        sp_col = _find_best_sampling_col(df)

        if time_col not in df.columns:
            raise HTTPException(status_code=500, detail="Missing time column (Start/Time).")
        if value_col not in df.columns:
            raise HTTPException(status_code=500, detail="Missing value column (Value).")
        if sp_col is None:
            raise HTTPException(status_code=422, detail=f"No samplingpoint column found for {pollutant_code}.")

        df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
        df[value_col] = pd.to_numeric(df[value_col], errors="coerce")
        df = df.dropna(subset=[time_col, value_col])

        # ---- robust samplingpoint match ----
        df[sp_col] = df[sp_col].astype(str).str.strip()
        want_raw = str(samplingpoint).strip()

        # 1) case-insensitive exact
        mask = df[sp_col].str.casefold() == want_raw.casefold()
        sub = df[mask]

        # 2) normalized exact (removes punctuation/spaces)
        if sub.empty:
            want_norm = _norm_token(want_raw)
            sp_norm = df[sp_col].map(_norm_token)
            sub = df[sp_norm == want_norm]

        # 3) fuzzy fallback (optional)
        used_samplingpoint = want_raw
        if sub.empty and allow_fuzzy:
            want_norm = _norm_token(want_raw)
            unique_vals = df[sp_col].dropna().astype(str).str.strip().unique().tolist()
            unique_norm = [_norm_token(v) for v in unique_vals]

            matches = difflib.get_close_matches(want_norm, unique_norm, n=3, cutoff=0.86)
            if len(matches) == 1:
                idx = unique_norm.index(matches[0])
                used_samplingpoint = unique_vals[idx]
                sub = df[df[sp_col].astype(str).str.strip().str.casefold() == used_samplingpoint.casefold()]

        if sub.empty:
            sample = sorted(df[sp_col].astype(str).str.strip().unique().tolist())[:30]
            raise HTTPException(
                status_code=404,
                detail={
                    "message": f"No data for samplingpoint '{samplingpoint}' for pollutant {pollutant_code}",
                    "some_available_samplingpoints": sample,
                },
            )

        df = sub[[time_col, value_col]].drop_duplicates(subset=[time_col], keep="last")
        df = df.sort_values(time_col).set_index(time_col)
        df.index.name = "Start"

        # hourly regularize + interpolate small gaps
        full_idx = pd.date_range(df.index.min(), df.index.max(), freq=FREQ)
        df = df.reindex(full_idx)
        df[value_col] = df[value_col].interpolate(method="time", limit=INTERP_LIMIT_HOURS)

        series = df[value_col].astype(float).dropna()
        if series.empty:
            raise HTTPException(status_code=404, detail="Series empty after cleaning.")

        # return series + the actual station identifier used
        return series, used_samplingpoint


model_store = ModelStore(MODEL_DIR)
history_store = ExcelHistoryStore(EXCEL_DATA_DIR)


# -----------------------------
# FEATURE ENGINEERING + WALK FORWARD
# (matches your training script structure) :contentReference[oaicite:3]{index=3}
# -----------------------------
def add_time_features(df: pd.DataFrame, ts_col: str) -> pd.DataFrame:
    ts = df[ts_col]
    df["hour"] = ts.dt.hour
    df["dow"] = ts.dt.dayofweek
    df["month"] = ts.dt.month
    df["dayofyear"] = ts.dt.dayofyear

    df["hour_sin"] = np.sin(2 * np.pi * df["hour"] / 24)
    df["hour_cos"] = np.cos(2 * np.pi * df["hour"] / 24)
    df["doy_sin"] = np.sin(2 * np.pi * df["dayofyear"] / 365.25)
    df["doy_cos"] = np.cos(2 * np.pi * df["dayofyear"] / 365.25)
    return df

def _align_X_to_model(model: Any, X: pd.DataFrame) -> pd.DataFrame:
    """
    If the model was fitted on a dataframe, scikit-learn stores feature_names_in_.
    Use it to enforce correct column order and detect mismatches early.
    """
    names = getattr(model, "feature_names_in_", None)
    if names is None:
        return X
    missing = [c for c in names if c not in X.columns]
    if missing:
        raise RuntimeError(
            f"Model expects features not present in request-time features: {missing}. "
            f"This usually means your model was trained with different lags/roll windows."
        )
    return X.reindex(columns=list(names))

def walk_forward_forecast(
    model: Any,
    history: pd.Series,
    future_index: pd.DatetimeIndex,
    lags: Tuple[int, ...] = DEFAULT_LAGS,
    rolls: Tuple[int, ...] = DEFAULT_ROLLS,
) -> pd.Series:
    y = history.copy()
    preds = []

    for t in future_index:
        row = pd.DataFrame(index=[t])
        row["Start"] = [t]
        row = add_time_features(row, "Start")

        for lag in lags:
            row[f"lag_{lag}"] = y.get(t - pd.Timedelta(hours=lag), np.nan)

        for w in rolls:
            window = y.loc[(t - pd.Timedelta(hours=w)):(t - pd.Timedelta(hours=1))]
            row[f"roll_mean_{w}"] = window.mean() if len(window) else np.nan
            row[f"roll_std_{w}"] = window.std() if len(window) else np.nan

        feature_cols = [c for c in row.columns if c != "Start"]
        if row[feature_cols].isna().any(axis=None):
            raise RuntimeError(
                f"Not enough history to compute features at {t}. "
                f"Fix: ensure hourly regularization + enough history for max lag/roll."
            )

        X = row[feature_cols]
        X = _align_X_to_model(model, X)

        yhat = float(model.predict(X)[0])
        preds.append(yhat)
        y.loc[t] = yhat

    return pd.Series(preds, index=future_index, name="PredictedValue")


# -----------------------------
# FASTAPI + WS LIVE
# -----------------------------
connected_clients: Set[WebSocket] = set()
latest_snapshot: Dict[str, Dict[str, Any]] = {}
event_loop: Optional[asyncio.AbstractEventLoop] = None
stop_event = threading.Event()

def build_ws_payload() -> str:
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
    while not stop_event.is_set():
        try:
            snap = fetch_latest_snapshot()
            if snap != latest_snapshot:
                latest_snapshot = snap
                if event_loop is not None:
                    asyncio.run_coroutine_threadsafe(send_to_all(), event_loop)
        except Exception as e:
            logger.warning("poll_loop error: %s", e)
        time.sleep(POLL_INTERVAL_SECONDS)


class PredictRequest(BaseModel):
    samplingpoint: str
    pollutant_id: int

    # choose ONE style:
    hours: int = Field(default=168, ge=1, le=MAX_HOURS)

    # optional “pick date” support:
    target_time: Optional[datetime] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None


class PredictAllRequest(BaseModel):
    samplingpoint: str
    pollutant_ids: Optional[List[int]] = None

    # NEW: overrides
    samplingpoints_by_pollutant: Optional[Dict[int, str]] = None

    # NEW: if true, missing data doesn't count as error
    skip_missing: bool = True

    hours: int = Field(default=168, ge=1, le=MAX_HOURS)
    target_time: Optional[datetime] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None


def _compute_requested_window(series: pd.Series, req: PredictRequest) -> Tuple[pd.Timestamp, pd.Timestamp]:
    last = pd.Timestamp(series.index.max())
    step = pd.Timedelta(hours=1)

    if req.target_time is not None:
        tgt = pd.Timestamp(req.target_time).floor("H")
        return tgt, tgt

    if req.start_time is None:
        start = last + step
    else:
        start = pd.Timestamp(req.start_time).floor("H")

    if req.end_time is not None:
        end = pd.Timestamp(req.end_time).floor("H")
    else:
        end = start + pd.Timedelta(hours=req.hours - 1)

    return start, end


def _predict_range_sync(req: PredictRequest) -> Dict[str, Any]:
    pollutant_info = POLLUTANTS.get(req.pollutant_id)
    if pollutant_info is None:
        raise HTTPException(status_code=400, detail="Invalid pollutant ID")

    model = model_store.get(req.pollutant_id)

    series, used_sp = history_store.get_series(pollutant_info["code"], req.samplingpoint, allow_fuzzy=True)
    series = series.sort_index()

    start, end = _compute_requested_window(series, req)

    # If entirely in the past/history, return observed (interpolated if needed)
    if end <= series.index.max():
        idx = pd.date_range(start, end, freq=FREQ)
        observed = series.reindex(idx).interpolate(method="time", limit=INTERP_LIMIT_HOURS)
        out = []
        for t, v in observed.items():
            if pd.isna(v):
                continue
            out.append({"start_time": t.isoformat(), "value": float(v), "kind": "observed"})
        return {
            "pollutant_id": req.pollutant_id,
            "unit": pollutant_info["unit"],
            "used_samplingpoint": used_sp,
            "predictions": out,
        }

    # Need forecast up to 'end'
    forecast_start = series.index.max() + pd.Timedelta(hours=1)
    future_idx = pd.date_range(forecast_start, end, freq=FREQ)

    preds = walk_forward_forecast(model, series, future_idx)

    # Combine history + preds
    combined = pd.concat([series, preds]).sort_index()

    # Return only requested window
    idx = pd.date_range(start, end, freq=FREQ)
    result = combined.reindex(idx)

    out = []
    for t, v in result.items():
        if pd.isna(v):
            continue
        kind = "predicted" if t > series.index.max() else "observed"
        out.append({"start_time": t.isoformat(), "value": float(v), "kind": kind})

    return {
        "pollutant_id": req.pollutant_id,
        "unit": pollutant_info["unit"],
        "used_samplingpoint": used_sp,
        "predictions": out,
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    global event_loop
    # Cassandra connect w/ retry
    try:
        connect_cassandra_with_retry()
    except Exception as e:
        logger.warning("Continuing without Cassandra live data: %s", e)

    event_loop = asyncio.get_running_loop()

    # Warm caches to avoid first-request lag (optional but recommended)
    try:
        for pid, info in POLLUTANTS.items():
            mp = os.path.join(MODEL_DIR, f"model_{pid}.joblib")
            if os.path.exists(mp):
                model_store.get(pid)
            # Pre-load Excel frames too
            history_store.load_pollutant_df(info["code"])
    except Exception as e:
        logger.warning("Warmup warning: %s", e)

    t = threading.Thread(target=poll_loop, daemon=True)
    t.start()

    yield

    stop_event.set()


app = FastAPI(title="Air Quality Backend (stable)", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# -----------------------------
# WS
# -----------------------------
@app.websocket("/ws/live")
async def ws_live(ws: WebSocket):
    await ws.accept()
    connected_clients.add(ws)

    if latest_snapshot:
        await ws.send_text(build_ws_payload())

    try:
        while True:
            # keep connection open; ignore client messages
            await ws.receive_text()
    except WebSocketDisconnect:
        connected_clients.discard(ws)
    except Exception:
        connected_clients.discard(ws)


# -----------------------------
# REST
# -----------------------------
@app.get("/api/pollutants")
def list_pollutants():
    # keep your original structure for Flutter compatibility
    return POLLUTANTS

@app.get("/api/history")
async def api_history(pollutant_id: int, samplingpoint: Optional[str] = None):
    info = POLLUTANTS.get(pollutant_id)
    if info is None:
        raise HTTPException(status_code=400, detail="Invalid pollutant ID")

    # load df (cached)
    df = history_store.load_pollutant_df(info["code"]).copy()

    time_col = _detect_column(df, ["start", "starttime", "time", "datetime"]) or "Start"
    value_col = _detect_column(df, ["value", "val", "concentration", "measurement"]) or "Value"
    sp_col = _find_best_sampling_col(df)

    if time_col not in df.columns or value_col not in df.columns:
        raise HTTPException(status_code=500, detail="Excel missing Start/Value columns")

    df[time_col] = pd.to_datetime(df[time_col], errors="coerce")
    df[value_col] = pd.to_numeric(df[value_col], errors="coerce")
    df = df.dropna(subset=[time_col, value_col])

    if samplingpoint is not None:
        if sp_col is None:
            raise HTTPException(status_code=422, detail="No samplingpoint column found for this pollutant")
        df[sp_col] = df[sp_col].astype(str).str.strip()
        want = str(samplingpoint).strip()
        df = df[df[sp_col].str.casefold() == want.casefold()]

    df = df.sort_values(time_col)
    df = df.drop_duplicates(subset=[time_col], keep="last")

    return (
        df[[time_col, value_col]]
        .rename(columns={time_col: "start_time", value_col: "value"})
        .assign(start_time=lambda d: d["start_time"].astype(str))
        .to_dict(orient="records")
    )

@app.get("/api/live")
def api_live(samplingpoint: str):
    if cassandra_session is None:
        return []
    # If samplingpoint isn't a partition key, Cassandra will throw unless you use ALLOW FILTERING.
    # This makes the endpoint robust for most schemas.
    try:
        rows = cassandra_session.execute(
            f"SELECT * FROM {TABLE_LATEST} WHERE samplingpoint=%s ALLOW FILTERING",
            (samplingpoint,)
        )
        return [r._asdict() for r in rows]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Live query failed: {e}")

@app.post("/api/predict")
async def api_predict(req: PredictRequest):
    # run blocking work in a thread so FastAPI doesn't stall under load
    try:
        return await asyncio.to_thread(_predict_range_sync, req)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Prediction failed")
        raise HTTPException(status_code=500, detail=f"Prediction error: {e}")

@app.post("/api/predict_all")
async def api_predict_all(req: PredictAllRequest):
    ids = req.pollutant_ids or list(POLLUTANTS.keys())
    sp_overrides = req.samplingpoints_by_pollutant or {}

    results = []
    for pid in ids:
        sp = sp_overrides.get(pid, req.samplingpoint)

        sub = PredictRequest(
            samplingpoint=sp,
            pollutant_id=pid,
            hours=req.hours,
            target_time=req.target_time,
            start_time=req.start_time,
            end_time=req.end_time,
        )

        try:
            r = await asyncio.to_thread(_predict_range_sync, sub)

            if req.target_time is not None:
                val = r["predictions"][0]["value"] if r["predictions"] else None
                results.append({
                    "pollutant_id": pid,
                    "unit": POLLUTANTS[pid]["unit"],
                    "used_samplingpoint": r.get("used_samplingpoint", sp),
                    "value": val,
                    "status": "ok" if val is not None else "no_value",
                })
            else:
                results.append({
                    "pollutant_id": pid,
                    "unit": POLLUTANTS[pid]["unit"],
                    "used_samplingpoint": r.get("used_samplingpoint", sp),
                    "predictions": r["predictions"],
                    "status": "ok",
                })

        except HTTPException as e:
            # If you want "predict all" to be resilient:
            if req.skip_missing and e.status_code == 404:
                results.append({
                    "pollutant_id": pid,
                    "unit": POLLUTANTS.get(pid, {}).get("unit"),
                    "used_samplingpoint": sp,
                    "status": "no_data",
                    "error": e.detail,
                })
            else:
                results.append({
                    "pollutant_id": pid,
                    "unit": POLLUTANTS.get(pid, {}).get("unit"),
                    "used_samplingpoint": sp,
                    "status": "error",
                    "error": e.detail,
                })

        except Exception as e:
            results.append({
                "pollutant_id": pid,
                "unit": POLLUTANTS.get(pid, {}).get("unit"),
                "used_samplingpoint": sp,
                "status": "error",
                "error": str(e),
            })

    return {
        "samplingpoint_default": req.samplingpoint,
        "target_time": req.target_time.isoformat() if req.target_time else None,
        "results": results,
    }