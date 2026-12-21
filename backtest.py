import itertools
import json
import logging
import math
import time

from kafka import KafkaConsumer, TopicPartition

from allocator import allocate
from market import BROKER, TOPIC, load_session, options, validate

ORDER_SIZE = 5000
MAX_RECORDS = 10_000
PARTITION = TopicPartition(TOPIC, 0)


def unique_fields(pairs):
    if len(pairs) != len(dict(pairs)):
        raise ValueError("Duplicate field")
    return dict(pairs)


def snapshot(consumer, day, allowed):
    venues = {}
    deadline = time.monotonic() + 10
    skipped = 0
    consumer.assign([PARTITION])
    start = consumer.beginning_offsets([PARTITION], timeout_ms=2000)[PARTITION]
    end = min(consumer.end_offsets([PARTITION], timeout_ms=2000)[PARTITION], start + MAX_RECORDS)
    consumer.seek(PARTITION, start)
    cursor = start
    while cursor < end:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        batch = consumer.poll(timeout_ms=min(500, int(1000 * remaining)), max_records=min(100, end - cursor))
        for msg in batch.get(PARTITION, []):
            if time.monotonic() >= deadline:
                raise ValueError("Snapshot time budget exceeded")
            if msg.offset < cursor or msg.offset >= end:
                raise ValueError("Unexpected offset outside frozen snapshot")
            cursor = msg.offset + 1
            try:
                if not isinstance(msg.value, bytes) or len(msg.value) > 1024:
                    raise ValueError("Invalid message size")
                record = json.loads(msg.value.decode("utf8"), object_pairs_hook=unique_fields)
                validate(record, day, allowed)
            except (ValueError, OverflowError, RecursionError):
                skipped += 1
                continue
            venues[record["publisher_id"]] = {
                "ask": record["ask_px_00"], "ask_size": record["ask_sz_00"], "fee": 0.0, "rebate": 0.0,
            }
            if len(venues) == 3:
                if skipped:
                    logging.warning("Dropped %d invalid records", skipped)
                return list(venues.values())
    raise ValueError(f"No complete snapshot within budget, dropped {skipped} invalid records")


def optimize(venues):
    grid = itertools.product([0.1, 0.2, 0.3, 0.4, 0.5], repeat=3)
    results = []
    for params in grid:
        split, cost = allocate(ORDER_SIZE, venues, *params)
        if split and sum(split) == ORDER_SIZE and math.isfinite(cost) and cost > 0:
            results.append((cost, params))
    if not results:
        raise ValueError("No feasible full allocation")
    cost, params = min(results)
    names = ["lambda_over", "lambda_under", "theta_queue"]
    return {"cost": cost, "params": dict(zip(names, params))}, [c for c, _ in results]


def main():
    import matplotlib.pyplot as plt

    day, allowed = options()
    df = load_session(day, allowed)
    if df["ask_sz_00"].sum() <= 0:
        raise ValueError("Cannot compute VWAP without displayed volume")
    consumer = KafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False,
                             group_id=None, auto_offset_reset="none",
                             fetch_max_bytes=1024 * 1024, max_partition_fetch_bytes=1024 * 1024)
    try:
        venues = snapshot(consumer, day, allowed)
    finally:
        consumer.close(autocommit=False)
    best_result, execution_costs = optimize(venues)

    # TWAP
    df['minute'] = df['ts_event'].dt.floor('60s')
    twap_df = df.groupby('minute').agg({'ask_px_00': 'mean'}).reset_index()
    twap_px = twap_df['ask_px_00'].mean()
    twap_cash = twap_px * ORDER_SIZE

    # VWAP
    df['vwap_num'] = df['ask_px_00'] * df['ask_sz_00']
    vwap_px = df['vwap_num'].sum() / df['ask_sz_00'].sum()
    vwap_cash = vwap_px * ORDER_SIZE

    # ---- Best Ask baseline (min ask px from CSV) ----
    best_ask_px = float(df['ask_px_00'].min())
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
    print(json.dumps(final_json, indent=4, allow_nan=False))

    plt.figure(figsize=(10, 6))
    plt.plot(execution_costs, linewidth=2)
    plt.xlabel("Parameter combination")
    plt.ylabel("Execution cost")
    plt.tight_layout()
    plt.savefig("results.png")


if __name__ == "__main__":
    main()
