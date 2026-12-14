"""Check a decoded frame before any other code sees it (blueprint section 5.1, step 5).

``parse_envelope`` returns a valid ``Envelope`` or raises ``InvalidMessage``.
The caller logs the reason and drops the message. Nothing invalid gets further.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ValidationError

from .messages import PAYLOAD_MODELS, PROTOCOL_VERSION, Envelope, HelloPayload, MessageType


class InvalidMessage(ValueError):
    """The frame was valid JSON but not a valid message of our protocol."""


def parse_envelope(obj: dict[str, Any]) -> Envelope:
    """Check the envelope and, where we have a model for it, the payload."""
    try:
        env = Envelope.model_validate(obj)
    except ValidationError as exc:
        raise InvalidMessage(_short(exc)) from exc
    if env.v != PROTOCOL_VERSION:
        raise InvalidMessage(f"protocol version {env.v}, we speak {PROTOCOL_VERSION}")
    model = PAYLOAD_MODELS.get(env.type)
    if model is not None:
        _check_payload(model, env.payload)
    return env


def hello_payload(env: Envelope) -> HelloPayload:
    """Return the HELLO payload of an envelope already checked by ``parse_envelope``."""
    if env.type is not MessageType.HELLO:
        raise InvalidMessage(f"expected HELLO, got {env.type}")
    return HelloPayload.model_validate(env.payload)


def payload_as[P: BaseModel](env: Envelope, model: type[P]) -> P:
    """Return the payload of an already checked envelope as its model."""
    if PAYLOAD_MODELS.get(env.type) is not model:
        raise InvalidMessage(f"{env.type} does not carry a {model.__name__}")
    return model.model_validate(env.payload)


def _check_payload(model: type[BaseModel], payload: dict[str, Any]) -> None:
    try:
        model.model_validate(payload)
    except ValidationError as exc:
        raise InvalidMessage(_short(exc)) from exc


def _short(exc: ValidationError) -> str:
    first = exc.errors()[0]
    where = ".".join(str(p) for p in first["loc"]) or "message"
    return f"{where}: {first['msg']} ({exc.error_count()} problem(s))"
