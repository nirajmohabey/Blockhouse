from datetime import date
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backtest import PARTITION, optimize, snapshot
from kafka_producer import replay
from market import load_session, validate

DAY = date(2025, 1, 2)
APPROVED = {1, 2, 3}
BASE = dict(publisher_id=1, ask_px_00=10, ask_sz_00=2000, ts_event="2025-01-02T13:36:32Z")


def source(records):
    consumer = Mock()
    consumer.beginning_offsets.return_value = {PARTITION: 7}
    consumer.end_offsets.return_value = {PARTITION: 7 + len(records)}
    consumer.poll.return_value = {PARTITION: [
        SimpleNamespace(offset=i, value=record) for i, record in enumerate(records, 7)
    ]}
    return consumer


def test_read_once_for_whole_grid():
    valid = [json.dumps(dict(BASE, publisher_id=p)).encode() for p in (1, 2, 3)]
    consumer = source([b"bad", None, b"{}", b"x" * 1025] + valid)
    best, costs = optimize(snapshot(consumer, DAY, APPROVED))
    assert len(costs) == 125 and best["cost"] == 50000
    consumer.poll.assert_called_once()
    consumer.seek.assert_called_once_with(PARTITION, 7)


@pytest.mark.parametrize("change", [
    {"publisher_id": True}, {"publisher_id": []}, {"publisher_id": 4}, {"extra": 1},
    {"ask_sz_00": -1}, {"ask_sz_00": 10_000_001}, {"ask_sz_00": 1.5},
    {"ask_px_00": 0}, {"ask_px_00": float("nan")}, {"ask_px_00": float("inf")},
    {"ts_event": "2025-01-03T13:36:33Z"}, {"ts_event": "invalid"},
])
def test_validation(change):
    with pytest.raises(ValueError):
        validate(dict(BASE, **change), DAY, APPROVED)


def test_no_result_for_missing_venues_or_volume():
    with pytest.raises(ValueError):
        snapshot(source([b"{}"]), DAY, APPROVED)
    with pytest.raises(ValueError):
        optimize([{"ask_size": 0, "ask": 1, "fee": 0, "rebate": 0}] * 3)


def test_poll_deadline(monkeypatch):
    clock = iter([0, 11])
    monkeypatch.setattr("backtest.time", SimpleNamespace(monotonic=lambda: next(clock)))
    consumer = source([b"{}"])
    with pytest.raises(ValueError):
        snapshot(consumer, DAY, APPROVED)
    consumer.poll.assert_not_called()


def session(tmp_path, last):
    path = tmp_path / "prices.csv"
    path.write_text("ts_event,publisher_id,ask_px_00,ask_sz_00\n"
                    "2025-01-02T13:36:33Z,1,10,2000\n" + last + ",2,10,2000\n")
    return load_session(DAY, APPROVED, path)


@pytest.mark.parametrize("end", ["2025-01-03T13:36:34Z", "2025-01-02T13:36:32Z", "2025-01-02T13:38:34Z"])
def test_bad_schedule_rejected_before_stream(tmp_path, end):
    with pytest.raises(ValueError):
        session(tmp_path, end)


def test_pacing(tmp_path, monkeypatch):
    data = session(tmp_path, "2025-01-02T13:36:34Z")
    waits = []
    clock = SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append)
    monkeypatch.setattr("kafka_producer.time", clock)
    producer = Mock()
    replay(data, producer)
    assert waits == [0.5, 0.5] and producer.send.call_count == 2


def test_integer_quotes_produce_json_and_plot(tmp_path, monkeypatch, capsys):
    import backtest
    data = session(tmp_path, "2025-01-02T13:36:34Z")
    broker = source([json.dumps(dict(BASE, publisher_id=p)).encode() for p in (1, 2, 3)])
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(backtest, "options", lambda: (DAY, APPROVED))
    monkeypatch.setattr(backtest, "load_session", lambda *_: data)
    monkeypatch.setattr(backtest, "KafkaConsumer", lambda **_: broker)
    backtest.main()
    assert json.loads(capsys.readouterr().out)["optimized"]["total_cash"] == 50000
    assert (tmp_path / "results.png").stat().st_size > 100
