"""Bounded, newline-delimited UTF-8 JSON messages over TCP."""
import json

MAX_FRAME = 4096

class ProtocolError(ValueError):
    pass


def encode(message):
    if not isinstance(message, dict):
        raise ProtocolError('Expected a JSON object')
    try:
        data = json.dumps(message, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')
    except (ValueError, TypeError, UnicodeError) as exc:
        raise ProtocolError('Invalid message') from exc
    if len(data) > MAX_FRAME:
        raise ProtocolError('Message too large')
    return data + b'\n'


def decode(data):
    if not data.endswith(b'\n') or len(data) > MAX_FRAME + 1:
        raise ProtocolError('Invalid or oversized frame')
    try:
        message = json.loads(data.decode('utf-8'))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ProtocolError('Invalid JSON') from exc
    if not isinstance(message, dict):
        raise ProtocolError('Expected a JSON object')
    return message


def receive(stream):
    data = stream.readline(MAX_FRAME + 2)
    return decode(data) if data else None
