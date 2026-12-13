"""Replay the weekly Waze profile into Kafka, one hourly slot at a time."""
import argparse
import json
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer
from config import settings as s
from ingestion.mendeley import find_workbook, read_traffic
from spark_jobs.common.cleaning import distance_km, travel_time_min

def to_event(r, monday):
    ts = monday + timedelta(days=r.day_index, hours=r.hour)
    return {
        "event_id": f"{r.origin_point}-{r.dest_point}_{ts:%Y%m%dT%H}",
        "schema_version": 1,
        "event_time": ts.strftime("%Y-%m-%dT%H:%M:%S"),
        "commune": r.commune,
        "origin_point": r.origin_point, "origin_lat": r.origin_lat, "origin_lon": r.origin_lon,
        "dest_point": r.dest_point, "dest_lat": r.dest_lat, "dest_lon": r.dest_lon,
        "distance_km": round(distance_km(r.distance_raw), 3),
        "travel_time_min": round(travel_time_min(r.travel_time_raw), 3),
        "tti": r.tti,
    }

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--speed", type=float, default=s.REPLAY_SPEED, help="0 = no pacing")
    p.add_argument("--max-hours", type=int, default=168)
    p.add_argument("--dry-run", action="store_true", help="print one event, send nothing")
    args = p.parse_args()

    monday = datetime.fromisoformat(s.REFERENCE_MONDAY)
    if monday.weekday() != 0:
        raise SystemExit("REFERENCE_MONDAY must be a Monday")
    df = read_traffic(find_workbook(s.MENDELEY_DIR)).sort_values(
        ["day_index", "hour", "origin_point", "dest_point"])
    slots = df.groupby(["day_index", "hour"], sort=True)

    if args.dry_run:
        print(json.dumps(to_event(next(df.itertuples()), monday), indent=2, ensure_ascii=False))
        return

    producer = KafkaProducer(bootstrap_servers=s.KAFKA_BOOTSTRAP, acks="all", linger_ms=50)
    start, sent = time.monotonic(), 0
    try:
        for i, (_, slot) in enumerate(slots):
            if i >= args.max_hours:
                break
            if args.speed > 0:  # absolute schedule: no drift
                time.sleep(max(0.0, start + i * 3600 / args.speed - time.monotonic()))
            futures = []
            for r in slot.itertuples(index=False):
                e = to_event(r, monday)
                futures.append(producer.send(
                    s.KAFKA_TOPIC,
                    key=f"{r.origin_point}-{r.dest_point}".encode(),
                    value=json.dumps(e, ensure_ascii=False).encode("utf-8")))
            producer.flush()
            for f in futures:
                f.get(timeout=10)  # raise if the broker rejected anything
            sent += len(futures)
            print(f"{e['event_time']}  sent={sent}", flush=True)
    except KeyboardInterrupt:
        print("stopped")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
