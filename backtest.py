import json
import time
import itertools
import pandas as pd
import matplotlib.pyplot as plt
from kafka import KafkaConsumer
from allocator import allocate

# CONFIG
TOPIC_NAME = "mock_l1_stream"
BOOTSTRAP_SERVERS = "localhost:9092"
ORDER_SIZE = 5000
CSV_PATH = "l1_day.csv"

# ---- Load CSV + compute TWAP, VWAP ----
df = pd.read_csv(CSV_PATH)
df["ts_event"] = pd.to_datetime(df["ts_event"])
df = df[(df["ts_event"].dt.time >= pd.to_datetime("13:36:32").time()) &
        (df["ts_event"].dt.time <= pd.to_datetime("13:45:14").time())]

# TWAP
df['minute'] = df['ts_event'].dt.floor('60s')
twap_df = df.groupby('minute').agg({'ask_px_00': 'mean'}).reset_index()
twap_px = twap_df['ask_px_00'].mean()
twap_cash = twap_px * ORDER_SIZE

# VWAP
df['vwap_num'] = df['ask_px_00'] * df['ask_sz_00']
vwap_px = df['vwap_num'].sum() / df['ask_sz_00'].sum()
vwap_cash = vwap_px * ORDER_SIZE

# ---- Kafka consumer init ----
consumer = KafkaConsumer(TOPIC_NAME,
                         bootstrap_servers=BOOTSTRAP_SERVERS,
                         value_deserializer=lambda m: json.loads(m.decode('utf-8')))

# ---- Param grid ----
lambda_over_values = [0.1, 0.2, 0.3, 0.4, 0.5]
lambda_under_values = [0.1, 0.2, 0.3, 0.4, 0.5]
theta_queue_values = [0.1, 0.2, 0.3, 0.4, 0.5]

param_grid = list(itertools.product(lambda_over_values, lambda_under_values, theta_queue_values))

best_result = None

# For plotting
execution_timestamps = []
execution_costs = []

# ---- Run param grid search ----
for lambda_over, lambda_under, theta_queue in param_grid:
    consumer.poll(timeout_ms=1000)
    consumer.seek_to_beginning()

    venues = {}
    executed_shares = 0
    cash_spent = 0

    for msg in consumer:
        snap = msg.value
        venue_id = snap["publisher_id"]

        venues[venue_id] = {
            "ask": snap["ask_px_00"],
            "ask_size": snap["ask_sz_00"],
            "fee": 0.0,       # update if needed
            "rebate": 0.0     # update if needed
        }

        if len(venues) >= 3:  # example
            venues_list = list(venues.values())
            split, cost = allocate(ORDER_SIZE, venues_list, lambda_over, lambda_under, theta_queue)

            executed_shares = ORDER_SIZE
            cash_spent = cost

            print(f"Params: LO={lambda_over} LU={lambda_under} TQ={theta_queue} -> Cost: {cash_spent}")

            if best_result is None or cash_spent < best_result["cost"]:
                best_result = {
                    "params": {
                        "lambda_over": lambda_over,
                        "lambda_under": lambda_under,
                        "theta_queue": theta_queue
                    },
                    "cost": cash_spent
                }

            # Save for plotting
            execution_timestamps.append(snap["ts_event"])
            execution_costs.append(cash_spent)

            break

# ---- Best Ask baseline (min ask px from CSV) ----
best_ask_px = df['ask_px_00'].min()
best_ask_cash = best_ask_px * ORDER_SIZE

# ---- Savings in bps ----
def bps(ref, optimized):
    return 10000 * (ref - optimized) / ref

# ---- Final JSON result ----
final_json = {
    "best_parameters": best_result["params"],
    "optimized": {
        "total_cash": best_result["cost"],
        "avg_fill_px": best_result["cost"] / ORDER_SIZE
    },
    "baselines": {
        "best_ask": {"total_cash": best_ask_cash, "avg_fill_px": best_ask_px},
        "twap": {"total_cash": twap_cash, "avg_fill_px": twap_px},
        "vwap": {"total_cash": vwap_cash, "avg_fill_px": vwap_px}
    },
    "savings_vs_baselines_bps": {
        "best_ask": bps(best_ask_cash, best_result["cost"]),
        "twap": bps(twap_cash, best_result["cost"]),
        "vwap": bps(vwap_cash, best_result["cost"])
    }
}

# ---- Print JSON result ----
print(json.dumps(final_json, indent=4))

# ---- Plot cumulative execution cost ----
plt.figure(figsize=(10, 6))
plt.plot(execution_timestamps, execution_costs, label='Optimized SOR', linewidth=2)
plt.xlabel('Timestamp')
plt.ylabel('Cumulative Cost')
plt.title('Cumulative Execution Cost')
plt.legend()
plt.grid(True)
plt.tight_layout()
plt.savefig('results.png')
print("Saved: results.png")
