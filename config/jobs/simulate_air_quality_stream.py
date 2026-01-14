import json
import time
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

# ---------- CONFIG ----------

DATA_DIR = Path("/opt/spark/jobs/data")

TIMEZONE_OFFSET_HOURS = 2

POLLUTANTS = {
    6001: ("PM 2.5", DATA_DIR / "pm2-5_data.parquet"),
    5:    ("PM10",   DATA_DIR / "pm10_data.parquet"),
    7:    ("O3",     DATA_DIR / "o3_data.parquet"),
    8:    ("NO2",    DATA_DIR / "no2_data.parquet"),
    10:   ("CO",     DATA_DIR / "co_data.parquet"),
}

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC     = "aq.airquality.raw"

EMIT_INTERVAL_SEC = 10.0

STATE_FILE = Path("/opt/spark/jobs/sim_state.json")
START_DATE_UTC = datetime(2025, 1, 1, 0, 0, 0)

# ---------- LOAD HISTORICAL STATS ----------

def load_stats():
    """
    For each pollutant, compute:
      - value range
      - list of samplingpoints
    """
    stats = {}
    for pid, (pname, path) in POLLUTANTS.items():
        if not path.exists():
            raise FileNotFoundError(f"Historical file not found: {path}")

        df = pd.read_parquet(path)

        v = df["Value"].astype(float)
        v_min = float(v.quantile(0.05))
        v_max = float(v.quantile(0.95))

        sps = sorted(df["Samplingpoint"].dropna().unique().tolist())
        if not sps:
            sps = [f"SP-{pid}-DEFAULT"]

        samplingpoints = [sps[0]]

        unit = df["Unit"].mode().iloc[0]

        stats[pid] = {
            "name": pname,
            "min": v_min,
            "max": v_max,
            "unit": unit,
            "samplingpoints": samplingpoints,
        }

    return stats


# ---------- STATE PERSISTENCE ----------

def load_next_start_time() -> datetime:
    if STATE_FILE.exists():
        data = json.loads(STATE_FILE.read_text())
        return datetime.fromisoformat(data["next_start_time"])
    else:
        return START_DATE_UTC

def save_next_start_time(dt: datetime):
    STATE_FILE.write_text(json.dumps({"next_start_time": dt.isoformat()}))


# ---------- SIMULATOR ----------

class AQSimulator:
    def __init__(self, stats, start_time: datetime):
        self.stats = stats
        self.current_start = start_time
        self.values = {}

    def _initial_value(self, pid):
        s = self.stats[pid]
        return random.uniform(s["min"], s["max"])

    def _next_value(self, sp, pid):
        key = (sp, pid)
        s = self.stats[pid]
        span = s["max"] - s["min"]
        sigma = span * 0.03  # ~3% of range

        if key not in self.values:
            base = self._initial_value(pid)
        else:
            base = self.values[key]

        delta = random.normalvariate(0, sigma)
        new_v = max(s["min"], min(s["max"], base + delta))
        self.values[key] = new_v
        return new_v

    def generate_hour_events(self):
        """
        Generate events for one simulated hour (self.current_start -> +1h)
        for all pollutants and all their samplingpoints.
        """
        start_t = self.current_start
        end_t = start_t + timedelta(hours=1)
        now = datetime.utcnow() + timedelta(hours=TIMEZONE_OFFSET_HOURS)

        events = []
        for pid, s in self.stats.items():
            sp = s["samplingpoints"][0]
            value = self._next_value(sp, pid)

            ev = {
                "Samplingpoint": sp,
                "Pollutant": pid,
                "Start_time": start_t.strftime("%Y-%m-%d %H:%M:%S"),
                "End_time": end_t.strftime("%Y-%m-%d %H:%M:%S"),
                "Value": round(value, 3),
                "Unit": s["unit"],
                "ResultTime": now.strftime("%Y-%m-%d %H:%M:%S"),
                "Pollutant_name": s["name"],
            }
            events.append(ev)

        # move to next hour
        self.current_start = end_t
        return events


def run():
    stats = load_stats()
    print("Loaded stats:")
    for pid, s in stats.items():
        print(f"  {pid} ({s['name']}): [{s['min']:.2f}, {s['max']:.2f}] "
              f"samplingpoints={len(s['samplingpoints'])}")

    next_start = load_next_start_time()
    print(f"Starting simulation at simulated time: {next_start.isoformat()}")

    sim = AQSimulator(stats, next_start)
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    try:
        while True:
            events = sim.generate_hour_events()
            # persist the *next* start time, so we resume from here on restart
            save_next_start_time(sim.current_start)

            for ev in events:
                payload = json.dumps(ev).encode("utf-8")
                producer.produce(KAFKA_TOPIC, payload)

            producer.poll(0)
            print(f"Generated {len(events)} events for hour starting {events[0]['Start_time']}")
            time.sleep(EMIT_INTERVAL_SEC)

    except KeyboardInterrupt:
        print("Stopping simulation...")
    finally:
        producer.flush()


if __name__ == "__main__":
    run()
