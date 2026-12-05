"""
7WD message serialization and deserialization (RFC 7WD-1, Section 8).

Converts between Python payload dicts and UTF-8 JSON payload bytes while
enforcing field types, enumerations, conditional fields, and payload size limits.
"""

import json
import re

from net.frame import (ACTION_ANNOUNCE, AGE_END, CARD_COMMIT, CARD_REVEAL,
                       DIRECT_MESSAGE, DISCONNECT, ERROR, GAME_END, GROUP_MESSAGE,
                       HAND_PASS, HEADER_SIZE, HELLO, HELLO_ACK, LOBBY_LEAVE,
                       LOBBY_PRESENCE, LOBBY_START_ACK, LOBBY_START_VOTE,
                       MAX_DATAGRAM, PING, PONG, RESOURCE_BUY, RESOURCE_OFFER,
                       RESOURCE_QUERY, RING_CONFIRM, SCORE_REPORT, SEED_COMMIT,
                       SEED_REVEAL, MalformedMessage, type_name)

MAX_PAYLOAD_BYTES = MAX_DATAGRAM - HEADER_SIZE
MAX_CHAT_BYTES = 1000

VALID_ACTIONS = {"BUILD", "WONDER_STAGE", "DISCARD"}
VALID_RESOURCES = {"WOOD", "ORE", "CLAY", "STONE", "GLASS", "PAPYRUS", "TEXTILE"}
VALID_WONDER_SIDES = {"A", "B"}
VALID_ERROR_CODES = {"COMMITMENT_MISMATCH", "RING_MISMATCH", "AGE_MISMATCH",
                     "SCORE_MISMATCH", "MALFORMED_MESSAGE", "OUT_OF_PHASE",
                     "TIMEOUT"}
VALID_DISCONNECT_REASONS = {"USER_QUIT", "QUORUM_LOST", "PROTOCOL_VIOLATION",
                            "TIMEOUT"}

_HEX_RE = re.compile(r"^[0-9a-f]+$")


# --------------------------------------------------------- field validators
def _req_dict(obj: object, ctx: str = "payload") -> dict:
    if not isinstance(obj, dict):
        raise MalformedMessage(f"{ctx} must be a JSON object")
    return obj


def _req_str(obj: dict, key: str, max_bytes: int = None, non_empty: bool = False) -> str:
    if key not in obj or not isinstance(obj[key], str):
        raise MalformedMessage(f"{key} must be a string")
    val = obj[key]
    if non_empty and not val:
        raise MalformedMessage(f"{key} must not be empty")
    if max_bytes is not None and len(val.encode("utf-8")) > max_bytes:
        raise MalformedMessage(f"{key} exceeds {max_bytes} UTF-8 bytes")
    return val


def _req_hex(obj: dict, key: str, length: int) -> str:
    val = _req_str(obj, key, non_empty=True)
    if len(val) != length or not _HEX_RE.match(val):
        raise MalformedMessage(f"{key} must be {length} lowercase hex chars")
    return val


def _req_int(obj: dict, key: str, min_val: int = None, max_val: int = None) -> int:
    # bool subclasses int in Python; reject booleans explicitly
    if key not in obj or isinstance(obj[key], bool) or not isinstance(obj[key], int):
        raise MalformedMessage(f"{key} must be an integer")
    val = obj[key]
    if min_val is not None and val < min_val:
        raise MalformedMessage(f"{key} must be >= {min_val}")
    if max_val is not None and val > max_val:
        raise MalformedMessage(f"{key} must be <= {max_val}")
    return val


def _req_enum(obj: dict, key: str, allowed: set) -> str:
    val = _req_str(obj, key, non_empty=True)
    if val not in allowed:
        raise MalformedMessage(f"{key} has invalid value {val!r}")
    return val


def _req_list(obj: dict, key: str, min_len: int = 0) -> list:
    if key not in obj or not isinstance(obj[key], list):
        raise MalformedMessage(f"{key} must be a list")
    if len(obj[key]) < min_len:
        raise MalformedMessage(f"{key} must have at least {min_len} item(s)")
    return obj[key]


# ---------------------------------------------------- payload schema rules
def _validate_action_announce(obj: dict) -> dict:
    action = _req_enum(obj, "action", VALID_ACTIONS)
    age = _req_int(obj, "age", 1, 3)
    turn = _req_int(obj, "turn", 1, 6)

    if action == "BUILD":
        card_id = _req_str(obj, "card_id", non_empty=True)
        cost_obj = _req_dict(obj.get("cost_paid"), "cost_paid")
        coins = _req_int(cost_obj, "coins", 0)
        raw_bought = _req_list(cost_obj, "resources_bought", min_len=0)
        bought = []
        for entry in raw_bought:
            item = _req_dict(entry, "resources_bought[]")
            bought.append({
                "from_seat": _req_int(item, "from_seat", 0, 6),
                "resource": _req_enum(item, "resource", VALID_RESOURCES),
                "qty": _req_int(item, "qty", 1),
            })
        return {
            "action": "BUILD",
            "age": age,
            "turn": turn,
            "card_id": card_id,
            "cost_paid": {
                "coins": coins,
                "resources_bought": bought,
            },
        }

    if action == "WONDER_STAGE":
        return {
            "action": "WONDER_STAGE",
            "age": age,
            "turn": turn,
            "stage_index": _req_int(obj, "stage_index", 0),
        }

    # DISCARD: no card_id or cost_paid on the wire
    return {
        "action": "DISCARD",
        "age": age,
        "turn": turn,
    }


def _validate_payload(mtype: int, obj: object) -> dict:
    d = _req_dict(obj)

    if mtype in (HELLO, HELLO_ACK):
        return {}

    if mtype == LOBBY_PRESENCE:
        return {
            "lobby_peer_id": _req_hex(d, "lobby_peer_id", 32),
            "display_name": _req_str(d, "display_name", non_empty=True),
            "host": _req_str(d, "host", non_empty=True),
            "port": _req_int(d, "port", 1, 65535),
        }

    if mtype == LOBBY_LEAVE:
        return {
            "lobby_peer_id": _req_hex(d, "lobby_peer_id", 32),
        }

    if mtype == LOBBY_START_VOTE:
        raw_participants = _req_list(d, "participants", min_len=1)
        participants = []
        for pid in raw_participants:
            if not isinstance(pid, str) or len(pid) != 32 or not _HEX_RE.match(pid):
                raise MalformedMessage("participants[] must be 32 lowercase hex chars")
            participants.append(pid)
        return {"participants": participants}

    if mtype == LOBBY_START_ACK:
        return {
            "participants_hash": _req_hex(d, "participants_hash", 64),
        }

    if mtype == SEED_COMMIT:
        return {
            "commitment": _req_hex(d, "commitment", 64),
        }

    if mtype == SEED_REVEAL:
        return {
            "nonce": _req_hex(d, "nonce", 64),
        }

    if mtype == RING_CONFIRM:
        return {
            "seat": _req_int(d, "seat", 0, 6),
            "wonder_board": _req_str(d, "wonder_board", non_empty=True),
            "wonder_side": _req_enum(d, "wonder_side", VALID_WONDER_SIDES),
        }

    if mtype == CARD_COMMIT:
        return {
            "age": _req_int(d, "age", 1, 3),
            "turn": _req_int(d, "turn", 1, 6),
            "commitment": _req_hex(d, "commitment", 64),
        }

    if mtype == CARD_REVEAL:
        age = _req_int(d, "age", 1, 3)
        turn = _req_int(d, "turn", 1, 6)
        action = _req_enum(d, "action", VALID_ACTIONS)
        nonce = _req_hex(d, "nonce", 64)
        out = {
            "age": age,
            "turn": turn,
            "action": action,
            "nonce": nonce,
        }
        if action == "BUILD":
            out["card_id"] = _req_str(d, "card_id", non_empty=True)
        return out

    if mtype == ACTION_ANNOUNCE:
        return _validate_action_announce(d)

    if mtype == HAND_PASS:
        age = _req_int(d, "age", 1, 3)
        turn = _req_int(d, "turn", 1, 6)
        raw_cards = _req_list(d, "cards", min_len=0)
        cards = []
        for c in raw_cards:
            if not isinstance(c, str) or not c:
                raise MalformedMessage("cards[] must be non-empty card_id strings")
            cards.append(c)
        if turn == 6 and len(cards) != 0:
            raise MalformedMessage("cards must be empty on turn 6")
        return {
            "age": age,
            "turn": turn,
            "cards": cards,
        }

    if mtype == RESOURCE_QUERY:
        return {
            "resource": _req_enum(d, "resource", VALID_RESOURCES),
            "qty": _req_int(d, "qty", 1),
        }

    if mtype == RESOURCE_OFFER:
        return {
            "resource": _req_enum(d, "resource", VALID_RESOURCES),
            "qty_available": _req_int(d, "qty_available", 0),
            "price_per_unit": _req_int(d, "price_per_unit", 1),
        }

    if mtype == RESOURCE_BUY:
        return {
            "resource": _req_enum(d, "resource", VALID_RESOURCES),
            "qty": _req_int(d, "qty", 1),
            "coins": _req_int(d, "coins", 0),
        }

    if mtype == AGE_END:
        return {
            "age": _req_int(d, "age", 1, 3),
            "shields": _req_int(d, "shields", 0),
        }

    if mtype == SCORE_REPORT:
        military = _req_int(d, "military")
        treasury = _req_int(d, "treasury")
        wonder = _req_int(d, "wonder")
        civilian = _req_int(d, "civilian")
        scientific = _req_int(d, "scientific")
        commercial = _req_int(d, "commercial")
        guilds = _req_int(d, "guilds")
        total = _req_int(d, "total")
        expected = military + treasury + wonder + civilian + scientific + commercial + guilds
        if total != expected:
            raise MalformedMessage(f"SCORE_REPORT total {total} != sum {expected}")
        return {
            "military": military,
            "treasury": treasury,
            "wonder": wonder,
            "civilian": civilian,
            "scientific": scientific,
            "commercial": commercial,
            "guilds": guilds,
            "total": total,
        }

    if mtype == GAME_END:
        winner_seat = _req_int(d, "winner_seat", 0, 6)
        raw_scores = _req_list(d, "final_scores", min_len=3)
        scores = []
        for entry in raw_scores:
            item = _req_dict(entry, "final_scores[]")
            scores.append({
                "seat": _req_int(item, "seat", 0, 6),
                "total": _req_int(item, "total"),
                "coins": _req_int(item, "coins", 0),
            })
        return {
            "winner_seat": winner_seat,
            "final_scores": scores,
        }

    if mtype == ERROR:
        code = _req_enum(d, "code", VALID_ERROR_CODES)
        offending_peer = _req_int(d, "offending_peer", 0, 6)
        detail = _req_str(d, "detail")
        out = {
            "code": code,
            "offending_peer": offending_peer,
            "detail": detail,
        }
        if "incident_id" in d and d["incident_id"] is not None:
            out["incident_id"] = _req_hex(d, "incident_id", 16)
        return out

    if mtype == PING:
        return {
            "sent_at_ms": _req_int(d, "sent_at_ms", 0),
        }

    if mtype == PONG:
        return {
            "echo_sent_at_ms": _req_int(d, "echo_sent_at_ms", 0),
        }

    if mtype == DISCONNECT:
        out = {
            "reason": _req_enum(d, "reason", VALID_DISCONNECT_REASONS),
        }
        if "offending_peer" in d and d["offending_peer"] is not None:
            out["offending_peer"] = _req_int(d, "offending_peer", 0, 6)
        return out

    if mtype in (DIRECT_MESSAGE, GROUP_MESSAGE):
        return {
            "text": _req_str(d, "text", max_bytes=MAX_CHAT_BYTES),
        }

    raise MalformedMessage(f"unsupported message type: {type_name(mtype)}")


# ---------------------------------------------------- public encode / decode
def encode_payload(mtype: int, payload: dict) -> bytes:
    """Validate payload dict for mtype and serialize to UTF-8 JSON bytes."""
    normalized = _validate_payload(mtype, payload)
    raw = json.dumps(normalized, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(raw) > MAX_PAYLOAD_BYTES:
        raise MalformedMessage(
            f"encoded payload for {type_name(mtype)} is {len(raw)} bytes "
            f"(max {MAX_PAYLOAD_BYTES} after {HEADER_SIZE}-byte header)"
        )
    return raw


def decode_payload(mtype: int, raw_payload: bytes) -> dict:
    """Deserialize UTF-8 JSON payload bytes into a validated dict for mtype."""
    if not isinstance(raw_payload, (bytes, bytearray)):
        raise MalformedMessage("raw_payload must be bytes")
    if len(raw_payload) > MAX_PAYLOAD_BYTES:
        raise MalformedMessage(
            f"payload for {type_name(mtype)} is {len(raw_payload)} bytes "
            f"(max {MAX_PAYLOAD_BYTES})"
        )
    try:
        text = bytes(raw_payload).decode("utf-8")
        obj = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MalformedMessage(f"invalid UTF-8/JSON in {type_name(mtype)} payload") from exc
    return _validate_payload(mtype, obj)