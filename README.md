# Single-session market replay

Use a dedicated local Kafka topic named `mock_l1_stream`. Both commands use partition zero. Provide the UTC trading date and 3–64 approved numeric publisher IDs from the feed agreement. For example, after substituting the date and IDs for your data, run the producer before the backtest.

```sh
python kafka_producer.py --date 2025-01-02 --publishers 1 2 3
python backtest.py --date 2025-01-02 --publishers 1 2 3
```

Use a trusted local broker and restrict topic writes to the producer. The allowlist checks IDs in the data. It cannot establish who wrote a message.

Use a single chronological UTC day in `l1_day.csv` (up to 128 MiB or 500,000 rows). The replay window is 13:36:32–13:45:14 UTC. Gaps above 30 seconds are rejected before connecting. The monotonic replay budget is 540 seconds, with individual waits of at most half a second. Ask prices must be finite in (0, 1,000,000] and ask sizes must be whole shares from 0 through 10,000,000.

The backtest freezes the available offset range at startup and reads in ascending order from the earliest retained offset. It spends at most 10 seconds polling up to 10,000 records. Invalid records are discarded and counted without printing their payloads. The first complete three-venue snapshot is reused for every grid point. An incomplete or unfillable snapshot produces no optimized result. Use an isolated topic per replay to avoid mixing runs.
