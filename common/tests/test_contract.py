import json
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from fanout_common.contract import (
    HEADER_ATTRIBUTES,
    ContractError,
    TaskCompletedEvent,
    decode,
    encode,
)


def make_event(**overrides) -> TaskCompletedEvent:
    args = {"user_id": "u-1", "task_id": "t-1", "title": "Write the plan"}
    args.update(overrides)
    return TaskCompletedEvent.create(**args)


def body_of(event: TaskCompletedEvent) -> dict:
    return json.loads(encode(event).value)


def valid_body() -> dict:
    return body_of(make_event())


def headers_of(event: TaskCompletedEvent) -> dict[str, bytes]:
    return dict(encode(event).headers)


# --- valid ---------------------------------------------------------------------------------


def test_create_fills_envelope_defaults():
    e = make_event()
    assert e.specversion == "1.0"
    assert e.type == "task.completed"
    assert e.source == "/task-api"
    assert e.schemaversion == "1.0.0"
    assert e.id.version == 7
    assert e.subject == e.data.task_id == "t-1"


def test_domain_names_map_to_cloudevents_fields():
    e = make_event()
    assert e.event_id == e.id
    assert e.occurred_at == e.time
    assert e.schema_version == e.schemaversion
    assert (e.user_id, e.task_id, e.title) == ("u-1", "t-1", "Write the plan")


def test_time_is_normalised_to_utc_and_serialised_with_z():
    plus_two = timezone(timedelta(hours=2))
    e = make_event(occurred_at=datetime(2026, 12, 6, 12, 0, tzinfo=plus_two))
    assert e.time == datetime(2026, 12, 6, 10, 0, tzinfo=UTC)
    assert body_of(e)["time"] == "2026-12-06T10:00:00Z"


def test_events_are_immutable():
    e = make_event()
    with pytest.raises(ValidationError):
        e.data = None  # type: ignore[misc]


# --- invalid -------------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["user_id", "task_id", "title"])
def test_empty_domain_fields_are_rejected(field):
    with pytest.raises(ValidationError):
        make_event(**{field: ""})


def test_event_id_must_be_uuid7():
    with pytest.raises(ValidationError, match="version 7"):
        make_event(event_id=uuid4())


def test_naive_datetime_is_rejected():
    with pytest.raises(ValidationError):
        make_event(occurred_at=datetime(2026, 12, 6, 10, 0))


@pytest.mark.parametrize("bad", ["1.0", "v1.0.0", "1.0.0.0", "01.0.0", "latest", ""])
def test_schemaversion_must_be_semver(bad):
    with pytest.raises(ValidationError):
        TaskCompletedEvent.model_validate({**valid_body(), "schemaversion": bad})


def test_type_and_specversion_are_fixed():
    with pytest.raises(ValidationError):
        TaskCompletedEvent.model_validate({**valid_body(), "type": "task.created"})
    with pytest.raises(ValidationError):
        TaskCompletedEvent.model_validate({**valid_body(), "specversion": "0.3"})


def test_subject_must_equal_task_id():
    with pytest.raises(ValidationError, match="subject"):
        TaskCompletedEvent.model_validate({**valid_body(), "subject": "other"})


def test_unknown_top_level_field_is_rejected():
    with pytest.raises(ValidationError, match="extra_forbidden|Extra inputs"):
        TaskCompletedEvent.model_validate({**valid_body(), "priority": "high"})


def test_unknown_data_field_is_rejected():
    body = valid_body()
    body["data"]["priority"] = "high"
    with pytest.raises(ValidationError, match="extra_forbidden|Extra inputs"):
        TaskCompletedEvent.model_validate(body)


# --- wire format ---------------------------------------------------------------------------


def test_encode_key_is_task_id_and_headers_mirror_body():
    e = make_event()
    msg = encode(e)
    body = json.loads(msg.value)
    headers = dict(msg.headers)

    assert msg.key == b"t-1"
    assert headers["content-type"] == b"application/cloudevents+json"
    for name in HEADER_ATTRIBUTES:
        assert headers[f"ce_{name}"].decode() == str(body[name])


def test_round_trip():
    e = make_event()
    msg = encode(e)
    assert decode(msg.value, msg.headers) == e


def test_decode_accepts_headers_in_any_order_with_extras():
    e = make_event()
    msg = encode(e)
    headers = [("traceparent", b"00-abc"), *reversed(msg.headers)]
    assert decode(msg.value, headers) == e


# --- decode failures all raise ContractError (consumers classify it as non-retryable) ----


def test_decode_rejects_invalid_json():
    msg = encode(make_event())
    with pytest.raises(ContractError):
        decode(b"{not json", msg.headers)


def test_decode_rejects_invalid_body():
    msg = encode(make_event())
    bad = json.loads(msg.value)
    bad["data"]["title"] = ""
    with pytest.raises(ContractError):
        decode(json.dumps(bad).encode(), msg.headers)


def test_decode_rejects_unknown_field():
    msg = encode(make_event())
    bad = {**json.loads(msg.value), "priority": "high"}
    with pytest.raises(ContractError):
        decode(json.dumps(bad).encode(), msg.headers)


@pytest.mark.parametrize("name", HEADER_ATTRIBUTES)
def test_decode_rejects_header_that_disagrees_with_body(name):
    msg = encode(make_event())
    tampered = [(k, b"tampered" if k == f"ce_{name}" else v) for k, v in msg.headers]
    with pytest.raises(ContractError, match=f"ce_{name}"):
        decode(msg.value, tampered)


@pytest.mark.parametrize("name", HEADER_ATTRIBUTES)
def test_decode_rejects_missing_header(name):
    msg = encode(make_event())
    without = [(k, v) for k, v in msg.headers if k != f"ce_{name}"]
    with pytest.raises(ContractError, match=f"missing header ce_{name}"):
        decode(msg.value, without)


def test_decode_reports_every_header_problem_at_once():
    msg = encode(make_event())
    broken = [(k, v) for k, v in msg.headers if k not in ("ce_id", "ce_type")]
    with pytest.raises(ContractError) as info:
        decode(msg.value, broken)
    assert "ce_id" in str(info.value) and "ce_type" in str(info.value)
