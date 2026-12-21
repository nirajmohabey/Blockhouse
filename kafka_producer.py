import json
import time

from kafka import KafkaProducer

from market import BROKER, TOPIC, load_session, options


def replay(df, producer):
    start = time.monotonic()
    initial = df.ts_event.iloc[0]
    for row in df.itertuples(index=False):
        offset = (row.ts_event - initial).total_seconds()
        if not 0 <= offset <= 522:
            raise ValueError("Invalid replay offset")
        while (remaining := start + offset - time.monotonic()) > 0:
            time.sleep(min(remaining, 0.5))
        if time.monotonic() - start >= 540:
            raise TimeoutError("Replay deadline exceeded")
        record = row._asdict()
        record["ts_event"] = row.ts_event.isoformat()
        producer.send(TOPIC, record, partition=0).get(timeout=2)


def main():
    day, allowed = options()
    df = load_session(day, allowed)
    producer = KafkaProducer(bootstrap_servers=BROKER, max_block_ms=2000,
                             value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf8"))
    try:
        replay(df, producer)
    finally:
        producer.close(timeout=2)


if __name__ == "__main__":
    main()
