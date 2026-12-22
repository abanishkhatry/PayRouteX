import json
import logging

from app.core.logging import JsonFormatter, correlation_id


def test_log_line_is_json_with_correlation_id_and_extras() -> None:
    record = logging.makeLogRecord({"msg": "hello %s", "args": ("x",), "payment_id": "p1"})
    token = correlation_id.set("abc")
    try:
        entry = json.loads(JsonFormatter().format(record))
    finally:
        correlation_id.reset(token)
    assert entry["message"] == "hello x"
    assert entry["correlation_id"] == "abc"
    assert entry["payment_id"] == "p1"
