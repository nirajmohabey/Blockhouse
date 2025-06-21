import pandas as pd
import json
import time
from kafka import KafkaProducer

# CONFIG
CSV_PATH = "l1_day.csv"
TOPIC_NAME = "mock_l1_stream"
BOOTSTRAP_SERVERS = "localhost:9092"

# Load CSV
df = pd.read_csv(CSV_PATH)

# Filter time window
df["ts_event"] = pd.to_datetime(df["ts_event"])
df = df[(df["ts_event"].dt.time >= pd.to_datetime("13:36:32").time()) &
        (df["ts_event"].dt.time <= pd.to_datetime("13:45:14").time())]

# Init Kafka producer
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS,
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

# Main loop — stream rows
prev_ts = None

for i, row in df.iterrows():
    # Build snapshot message
    msg = {
        "publisher_id": row["publisher_id"],
        "ask_px_00": row["ask_px_00"],
        "ask_sz_00": row["ask_sz_00"],
        "ts_event": str(row["ts_event"])
    }

    # Simulate pacing
    curr_ts = row["ts_event"].timestamp()
    if prev_ts:
        delta = curr_ts - prev_ts
        if delta > 0:
            time.sleep(delta)
    prev_ts = curr_ts

    # Send message
    producer.send(TOPIC_NAME, msg)
    print(f"Sent: {msg}")

producer.flush()
producer.close()
