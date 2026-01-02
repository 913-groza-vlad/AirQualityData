import os
import json
import time
import asyncio
import threading
from typing import Dict, Any, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from cassandra.cluster import Cluster

app = FastAPI(
    title="Air Quality Realtime Backend (Cassandra)",
    description="WebSocket backend streaming latest air-quality measurements from Cassandra",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ------------------- Config (override via env if needed) -------------------

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "airquality")
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "3.0"))

# We use the sensor_latest table for the UI
TABLE_LATEST = os.getenv("CASSANDRA_TABLE_LATEST", "sensor_latest")

# ------------------- Global state -------------------

cassandra_session = None

connected_clients: Set[WebSocket] = set()
latest_snapshot: Dict[str, Dict[str, Any]] = {}
event_loop: asyncio.AbstractEventLoop | None = None


def connect_cassandra():
    """Create a global Cassandra session."""
    global cassandra_session
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    cassandra_session = cluster.connect()
    cassandra_session.set_keyspace(CASSANDRA_KEYSPACE)
    print(f"[Cassandra] Connected to {CASSANDRA_HOST}:{CASSANDRA_PORT} keyspace={CASSANDRA_KEYSPACE}")


def fetch_latest_from_cassandra() -> Dict[str, Dict[str, Any]]:
    """
    Query Cassandra for latest values and return a dict keyed by pollutant_id.
    """
    assert cassandra_session is not None, "Cassandra session not initialized"

    rows = cassandra_session.execute(f"SELECT * FROM {TABLE_LATEST};")

    snapshot: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        pid = row.pollutant_id
        key = str(pid)
        snapshot[key] = {
            "samplingpoint": row.samplingpoint,
            "pollutant_id": row.pollutant_id,
            "pollutant_name": row.pollutant_name,
            "value": float(row.value) if row.value is not None else None,
            "unit": row.unit,
            "start_time": row.start_time.isoformat() if row.start_time else None,
            "end_time": row.end_time.isoformat() if row.end_time else None,
            "result_time": row.result_time.isoformat() if row.result_time else None,
        }
    return snapshot


def build_ws_payload() -> str:
    """
    Build JSON snapshot payload for WebSocket clients.
    {
      "type": "snapshot",
      "data": [ ... rows ... ]
    }
    """
    return json.dumps({
        "type": "snapshot",
        "data": list(latest_snapshot.values()),
    })


async def send_snapshot_to_all():
    """Send the current snapshot to all connected WebSocket clients."""
    if not connected_clients or not latest_snapshot:
        return

    payload = build_ws_payload()
    dead_clients = []

    for ws in list(connected_clients):
        try:
            await ws.send_text(payload)
        except Exception:
            dead_clients.append(ws)

    for ws in dead_clients:
        connected_clients.discard(ws)


def cassandra_poll_loop():
    """
    Background thread:
      - Polls Cassandra sensor_latest every POLL_INTERVAL_SECONDS
      - If data changed, updates latest_snapshot and triggers a broadcast
    """
    global latest_snapshot, event_loop

    print(f"[Poller] Starting Cassandra poll loop every {POLL_INTERVAL_SECONDS} seconds")
    while True:
        try:
            snapshot = fetch_latest_from_cassandra()
        except Exception as e:
            print(f"[Poller] Error querying Cassandra: {e}")
            time.sleep(POLL_INTERVAL_SECONDS)
            continue

        if snapshot != latest_snapshot:
            latest_snapshot = snapshot
            if event_loop is not None:
                asyncio.run_coroutine_threadsafe(send_snapshot_to_all(), event_loop)

        time.sleep(POLL_INTERVAL_SECONDS)


# ------------------- FastAPI lifecycle -------------------

@app.on_event("startup")
async def on_startup():
    """
    On startup:
      - Connect to Cassandra
      - Remember main event loop
      - Start poller thread
    """
    global event_loop
    connect_cassandra()
    event_loop = asyncio.get_running_loop()

    t = threading.Thread(target=cassandra_poll_loop, daemon=True)
    t.start()
    print("[Backend] Cassandra poller thread started")


@app.on_event("shutdown")
async def on_shutdown():
    print("[Backend] Shutting down")


# ------------------- WebSocket endpoint -------------------

@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket):
    """
    WebSocket endpoint for live air-quality data.

    Protocol is very simple:
      - On connect: send the current snapshot (if available)
      - Whenever Cassandra data changes, a new snapshot is pushed automatically.
      - Client doesn't need to send messages; just keeps the connection open.
    """
    await websocket.accept()
    connected_clients.add(websocket)
    print("[WS] Client connected. Total:", len(connected_clients))

    if latest_snapshot:
        await websocket.send_text(build_ws_payload())

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        print("[WS] Client disconnected")
        connected_clients.discard(websocket)
    except Exception as e:
        print(f"[WS] Error: {e}")
        connected_clients.discard(websocket)
