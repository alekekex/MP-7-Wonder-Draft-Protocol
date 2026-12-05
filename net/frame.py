import struct

HEADER_FMT = "!BBBB16sHHII"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
assert HEADER_SIZE == 32

PROTOCOL_VERSION = 1
MAX_DATAGRAM = 1200            
LOBBY_SENTINEL = 0xFFFF

FLAG_ACK = 0x80
FLAG_RETRANSMIT = 0x40
FLAG_MASK = FLAG_ACK | FLAG_RETRANSMIT

BARE_ACK_TYPE = 0x00

LOBBY_PRESENCE, LOBBY_LEAVE, LOBBY_START_VOTE, LOBBY_START_ACK = 0x01, 0x02, 0x03, 0x04
HELLO, HELLO_ACK = 0x05, 0x06
SEED_COMMIT, SEED_REVEAL, RING_CONFIRM = 0x07, 0x08, 0x09
CARD_COMMIT, CARD_REVEAL, ACTION_ANNOUNCE, HAND_PASS = 0x0A, 0x0B, 0x0C, 0x0D
RESOURCE_QUERY, RESOURCE_OFFER, RESOURCE_BUY = 0x0E, 0x0F, 0x10
AGE_END, SCORE_REPORT, GAME_END = 0x11, 0x12, 0x13
ERROR, PING, PONG, DISCONNECT = 0x14, 0x15, 0x16, 0x17
DIRECT_MESSAGE, GROUP_MESSAGE = 0x18, 0x19

MSG_NAMES = {
    BARE_ACK_TYPE: "BARE_ACK",
    0x01: "LOBBY_PRESENCE", 0x02: "LOBBY_LEAVE", 0x03: "LOBBY_START_VOTE",
    0x04: "LOBBY_START_ACK", 0x05: "HELLO", 0x06: "HELLO_ACK",
    0x07: "SEED_COMMIT", 0x08: "SEED_REVEAL", 0x09: "RING_CONFIRM",
    0x0A: "CARD_COMMIT", 0x0B: "CARD_REVEAL", 0x0C: "ACTION_ANNOUNCE",
    0x0D: "HAND_PASS", 0x0E: "RESOURCE_QUERY", 0x0F: "RESOURCE_OFFER",
    0x10: "RESOURCE_BUY", 0x11: "AGE_END", 0x12: "SCORE_REPORT",
    0x13: "GAME_END", 0x14: "ERROR", 0x15: "PING", 0x16: "PONG",
    0x17: "DISCONNECT", 0x18: "DIRECT_MESSAGE", 0x19: "GROUP_MESSAGE",
}

LOBBY_TYPES = {0x01, 0x02, 0x03, 0x04}
UNRELIABLE_TYPES = LOBBY_TYPES | {PING, PONG, DISCONNECT}
RELIABLE_TYPES = set(range(0x05, 0x1A)) - UNRELIABLE_TYPES

def type_name(mtype: int) -> str:
    return MSG_NAMES.get(mtype, f"0x{mtype:02X}")

class MalformedMessage(ValueError):
    pass

def pack(msg_type, flags, session_id: bytes, sender_id, seq, ack, payload: bytes = b"") -> bytes:
    if len(session_id) != 16:
        raise ValueError("session_id must be exactly 16 bytes")
    data = struct.pack(HEADER_FMT, PROTOCOL_VERSION, msg_type, flags & FLAG_MASK, 0,
                       session_id, sender_id, len(payload), seq, ack) + payload
    if len(data) > MAX_DATAGRAM:
        raise ValueError(f"datagram is {len(data)} bytes; limit is {MAX_DATAGRAM}")
    return data

def unpack(data: bytes):
    if len(data) < HEADER_SIZE:
        raise MalformedMessage("short datagram")
    ver, mtype, flags, _rsv, sid, sender, plen, seq, ack = struct.unpack(HEADER_FMT, data[:HEADER_SIZE])
    flags &= FLAG_MASK                      # reserved bits ignored on receipt
    if ver != PROTOCOL_VERSION:
        raise MalformedMessage("bad version")
    if len(data) - HEADER_SIZE != plen:
        raise MalformedMessage("payload length mismatch")
    if mtype == BARE_ACK_TYPE:
        if not (flags & FLAG_ACK) or plen != 0:
            raise MalformedMessage("bare ACK must carry ACK flag and empty payload")
    elif not (0x01 <= mtype <= 0x19):
        raise MalformedMessage("unknown type")
    if sender == 0 or (sender == LOBBY_SENTINEL and mtype not in LOBBY_TYPES):
        raise MalformedMessage("invalid sender id")
    return mtype, flags, sid, sender, seq, ack, data[HEADER_SIZE:]
