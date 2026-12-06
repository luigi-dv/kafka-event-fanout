"""The `task.completed` event contract: a CloudEvents 1.0 envelope (structured mode).

Kafka only sees bytes (key, value, headers). Everything here is convention enforced in
code: the body is the source of truth (D9) and the `ce_*` headers mirror it for routing.

This module has no Kafka types: `encode` returns plain bytes and `decode` takes them.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, Self
from uuid import UUID

import uuid_utils.compat as uuid_compat
from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

SCHEMA_VERSION = "1.0.0"
EVENT_TYPE = "task.completed"
DEFAULT_SOURCE = "/task-api"
CONTENT_TYPE = "application/cloudevents+json"

# Attributes mirrored into `ce_<name>` headers (D9). Values come from the JSON body.
HEADER_ATTRIBUTES = ("id", "type", "source", "subject", "time", "specversion", "schemaversion")

_SEMVER = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")


class ContractError(ValueError):
    """The bytes on the wire do not satisfy the contract.

    One exception for every contract failure (bad JSON, bad fields, unknown fields, header
    mismatch). Consumers treat it as non-retryable and send the message to the DLQ (D17).
    """


def _is_uuid7(value: UUID) -> UUID:
    if value.version != 7:
        raise ValueError(f"must be a UUID version 7, got version {value.version}")
    return value


def _is_semver(value: str) -> str:
    if not _SEMVER.match(value):
        raise ValueError("must be MAJOR.MINOR.PATCH, for example 1.0.0")
    return value


def _to_utc(value: datetime) -> datetime:
    return value.astimezone(UTC)


UUID7 = Annotated[UUID, AfterValidator(_is_uuid7)]
SemVer = Annotated[str, AfterValidator(_is_semver)]
UtcDatetime = Annotated[AwareDatetime, AfterValidator(_to_utc)]
NonEmpty = Annotated[str, Field(min_length=1)]


class _Strict(BaseModel):
    # extra="forbid": drift fails loudly (D8). frozen: events are values, not mutable state.
    model_config = ConfigDict(extra="forbid", frozen=True)


class TaskCompletedData(_Strict):
    user_id: NonEmpty
    task_id: NonEmpty
    title: NonEmpty


class TaskCompletedEvent(_Strict):
    """CloudEvents envelope. Field names are the CloudEvents ones; the domain names from the
    brief (event_id, occurred_at, ...) are available as read-only properties."""

    specversion: Literal["1.0"] = "1.0"
    id: UUID7
    type: Literal["task.completed"] = EVENT_TYPE
    source: NonEmpty = DEFAULT_SOURCE
    subject: NonEmpty
    time: UtcDatetime
    schemaversion: SemVer = SCHEMA_VERSION
    datacontenttype: Literal["application/json"] = "application/json"
    data: TaskCompletedData

    @model_validator(mode="after")
    def _subject_is_task_id(self) -> Self:
        if self.subject != self.data.task_id:
            raise ValueError("subject must equal data.task_id")
        return self

    @classmethod
    def create(
        cls,
        *,
        user_id: str,
        task_id: str,
        title: str,
        occurred_at: datetime | None = None,
        event_id: UUID | None = None,
    ) -> Self:
        return cls(
            id=event_id or uuid_compat.uuid7(),
            subject=task_id,
            time=occurred_at or datetime.now(UTC),
            data=TaskCompletedData(user_id=user_id, task_id=task_id, title=title),
        )

    @property
    def event_id(self) -> UUID:
        return self.id

    @property
    def occurred_at(self) -> datetime:
        return self.time

    @property
    def schema_version(self) -> str:
        return self.schemaversion

    @property
    def user_id(self) -> str:
        return self.data.user_id

    @property
    def task_id(self) -> str:
        return self.data.task_id

    @property
    def title(self) -> str:
        return self.data.title


@dataclass(frozen=True)
class WireMessage:
    """What goes on the wire. Plain bytes, no Kafka client types."""

    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]]


def encode(event: TaskCompletedEvent) -> WireMessage:
    """Build body and headers together so they cannot differ (D9). Key is `task_id` (D12)."""
    value = event.model_dump_json().encode()
    body: dict[str, Any] = json.loads(value)
    headers = [("content-type", CONTENT_TYPE.encode())]
    headers += [(f"ce_{name}", str(body[name]).encode()) for name in HEADER_ATTRIBUTES]
    return WireMessage(key=event.task_id.encode(), value=value, headers=headers)


def decode(value: bytes, headers: Iterable[tuple[str, bytes]]) -> TaskCompletedEvent:
    """Validate the body, then require every `ce_*` header to match it (D47).

    Raises ContractError for any failure, so callers need one except clause.
    """
    try:
        event = TaskCompletedEvent.model_validate_json(value)
    except ValidationError as exc:
        raise ContractError(f"invalid event body: {exc}") from exc

    body: dict[str, Any] = json.loads(value)
    received = {name: raw for name, raw in headers}
    problems: list[str] = []
    for name in HEADER_ATTRIBUTES:
        header = f"ce_{name}"
        raw = received.get(header)
        if raw is None:
            problems.append(f"missing header {header}")
        elif _as_text(raw) != str(body[name]):
            problems.append(f"header {header} does not match body")
    if problems:
        raise ContractError("; ".join(problems))
    return event


def _as_text(raw: bytes) -> str | None:
    try:
        return raw.decode()
    except UnicodeDecodeError:
        return None
