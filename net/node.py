import asyncio
import json
import random
import socket
import sys
import time

from net.frame import (HELLO, HELLO_ACK, PING, PONG, BARE_ACK_TYPE, FLAG_ACK, FLAG_RETRANSMIT, LOBBY_SENTINEL, LOBBY_TYPES, MalformedMessage, pack, type_name, unpack)
from net.channel import Channel, Timing
from net.message import decode_payload, encode_payload

LOBBY_PORT = 7777
T_JOIN_TIMEOUT = 10.0
DEFAULT_BROADCAST = "255.255.255.255"

class _Proto(asyncio.DatagramProtocol):
    def __init__(self, handler, err_handler=None):
        self.handler = handler
        self.err_handler = err_handler

    def datagram_received(self, data, addr):
        self.handler(data, addr)

    def error_received(self, exc):
        if self.err_handler:
            self.err_handler(exc)


def _disable_udp_connreset(sock):
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass

class PeerNode:
    def __init__(self, session_id: bytes, my_peer_id: int = LOBBY_SENTINEL,
                 host: str = "0.0.0.0", port: int = 0, timing: Timing = None,
                 verbose: bool = False, log_acks: bool = False,
                 loss_rate: float = 0.0, dup_rate: float = 0.0,
                 delay_range=(0.0, 0.0), seed=None,
                 on_message=None, on_lobby=None, on_channel_failed=None,
                 on_malformed=None, out=None):
        self.session_id = session_id
        self.my_peer_id = my_peer_id
        self.host, self.port = host, port
        self.timing = timing or Timing()
        self.verbose, self.log_acks = verbose, log_acks
        self.loss_rate, self.dup_rate, self.delay_range = loss_rate, dup_rate, delay_range
        self.rng = random.Random(seed)
        self._early_messages = []
        self._on_message = on_message
        self.on_lobby = on_lobby or (lambda t, p, a: None)
        self.on_channel_failed = on_channel_failed or (lambda pid: None)
        self.on_malformed = on_malformed or (lambda addr, why, raw: None)
        self.out = out or sys.stdout

        self.loop = None
        self.game_transport = None
        self.game_addr = None
        self.lobby_transport = None
        self.lobby_port = LOBBY_PORT
        self.lobby_dests = []
        self.channels = {}
        self.peer_addrs = {}
        self.hello_acked = set()
        self._pings = {}
        self.stats = {"sim_dropped": 0, "sim_duplicated": 0, "malformed": 0, "unknown_sender": 0, "wrong_session": 0}

    async def start(self):
        self.loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.host, self.port))
        _disable_udp_connreset(sock)
        self.game_transport, _ = await self.loop.create_datagram_endpoint(
            lambda: _Proto(self._on_game_datagram), sock=sock)
        self.game_addr = sock.getsockname()
        return self.game_addr

    async def start_lobby(self, lobby_port: int = LOBBY_PORT, broadcast_addr: str = DEFAULT_BROADCAST,
                          dests=None):
        self.loop = self.loop or asyncio.get_running_loop()
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.bind(("", lobby_port))
        _disable_udp_connreset(s)
        self.lobby_port = lobby_port
        self.lobby_dests = dests or [(broadcast_addr, lobby_port)]
        self.lobby_transport, _ = await self.loop.create_datagram_endpoint(
            lambda: _Proto(self._on_lobby_datagram), sock=s)

    def close_lobby(self):
        if self.lobby_transport:
            self.lobby_transport.close()
            self.lobby_transport = None

    def set_my_peer_id(self, peer_id: int):
        self.my_peer_id = peer_id
        for ch in self.channels.values():
            ch.my_id = peer_id

    def send_lobby(self, mtype: int, payload=b"", dests=None):
        if mtype not in LOBBY_TYPES:
            raise ValueError("send_lobby is only for LOBBY_* message types")
        if not self.lobby_transport:
            raise RuntimeError("lobby socket not started")
        payload = self._encode_payload(mtype, payload)
        data = pack(mtype, 0, self.session_id, LOBBY_SENTINEL, 0, 0, payload)
        self._log_wire("SEND", "LOBBY", mtype, 0, 0, 0, payload)
        for dest in (dests or self.lobby_dests):
            self._sim_send(self.lobby_transport, data, dest)

    def _on_lobby_datagram(self, data, addr):
        try:
            mtype, flags, sid, sender, seq, ack, payload = unpack(data)
        except MalformedMessage as e:
            self.stats["malformed"] += 1
            self._note(f"lobby: dropped malformed datagram from {addr}: {e}")
            return
        if sid != self.session_id:
            return
        if mtype not in LOBBY_TYPES or sender != LOBBY_SENTINEL:
            return
        self._log_wire("RECV", "LOBBY", mtype, flags, seq, ack, payload)
        try:
            self.on_lobby(mtype, payload, addr)
        except Exception:
            import traceback
            traceback.print_exc()

    def add_peer(self, peer_id: int, addr, ):
        if peer_id in self.channels:
            raise ValueError(f"peer {peer_id} already registered")
        addr = (addr[0], int(addr[1]))
        self.peer_addrs[peer_id] = addr
        self.channels[peer_id] = Channel(
            self.loop, self.session_id, self.my_peer_id, peer_id,
            send_raw=lambda data, a=addr: self._sim_send(self.game_transport, data, a),
            deliver=self._deliver, on_failed=self._channel_failed,
            timing=self.timing, log=self._log_wire)

    def remove_peer(self, peer_id: int):
        ch = self.channels.pop(peer_id, None)
        if ch:
            ch.close()
        self.peer_addrs.pop(peer_id, None)
        self.hello_acked.discard(peer_id)

    def failed_peers(self):
        return sorted(p for p, c in self.channels.items() if c.failed)

    def live_peers(self):
        return sorted(p for p, c in self.channels.items() if not c.failed)

    def _channel_failed(self, peer_id):
        self._note(f"!!! CHANNEL TO PEER {peer_id} FAILED after RETRY_MAX timeouts "
                   f"(sending direction dead for the rest of the session")
        self.on_channel_failed(peer_id)

    @staticmethod
    def _to_bytes(payload):
        if isinstance(payload, (bytes, bytearray)):
            return bytes(payload)
        if isinstance(payload, str):
            return payload.encode("utf-8")
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")

    def _encode_payload(self, mtype: int, payload) -> bytes:
        if isinstance(payload, (bytes, bytearray)):
            obj = decode_payload(mtype, bytes(payload))
            return encode_payload(mtype, obj)
        if isinstance(payload, str):
            try:
                obj = json.loads(payload)
            except json.JSONDecodeError as exc:
                raise MalformedMessage("payload string is not valid JSON") from exc
            return encode_payload(mtype, obj)
        return encode_payload(mtype, payload)

    def send(self, peer_id: int, mtype: int, payload=b""):
        if mtype in LOBBY_TYPES or mtype == BARE_ACK_TYPE:
            raise ValueError("use send_lobby() for lobby types")
        ch = self.channels[peer_id]
        raw = self._encode_payload(mtype, payload)
        return ch.send(mtype, raw)

    def broadcast(self, mtype: int, payload=b"", exclude=()):
        data = self._encode_payload(mtype, payload)
        sent = []
        for pid, ch in list(self.channels.items()):
            if pid in exclude or ch.failed:
                continue
            if ch.send(mtype, data) is not None:
                sent.append(pid)
        return sent

    def _on_game_datagram(self, data, addr):
        try:
            mtype, flags, sid, sender, seq, ack, payload = unpack(data)
            if sid == self.session_id and mtype != BARE_ACK_TYPE:
                decode_payload(mtype, payload)
        except MalformedMessage as e:
            self.stats["malformed"] += 1
            self._note(f"malformed datagram from {addr}: {e}")
            self.on_malformed(addr, str(e), data)
            return
        if sid != self.session_id:
            self.stats["wrong_session"] += 1
            return
        ch = self.channels.get(sender)
        if ch is None:
            self.stats["unknown_sender"] += 1
            self._note(f"dropped datagram from unknown peer id {sender} at {addr}")
            return
        self._log_wire("RECV", sender, mtype, flags, seq, ack, payload)
        ch.handle(mtype, flags, seq, ack, payload)

    @property
    def on_message(self):
        return self._on_message if self._on_message is not None else self._buffer_or_noop

    @on_message.setter
    def on_message(self, handler):
        if handler == self._buffer_or_noop:
            handler = None
        self._on_message = handler
        if handler is not None and self._early_messages:
            buffered = list(self._early_messages)
            self._early_messages.clear()
            for pid, mtype, payload in buffered:
                handler(pid, mtype, payload)

    def _buffer_or_noop(self, peer_id, mtype, payload):
        if self._on_message is not None:
            self._on_message(peer_id, mtype, payload)
        else:
            self._early_messages.append((peer_id, mtype, payload))

    def _deliver(self, peer_id, mtype, payload):
        decoded = decode_payload(mtype, payload)
        if mtype == HELLO:
            self.channels[peer_id].send(HELLO_ACK, encode_payload(HELLO_ACK, {}))
        elif mtype == HELLO_ACK:
            self.hello_acked.add(peer_id)
        elif mtype == PING:
            echo = decoded["sent_at_ms"]
            self.channels[peer_id].send(PONG, encode_payload(PONG, {"echo_sent_at_ms": echo}))
        elif mtype == PONG:
            self._on_pong(peer_id, decoded)
        elif self._on_message is not None:
            self._on_message(peer_id, mtype, payload)
        else:
            self._early_messages.append((peer_id, mtype, payload))

    async def handshake(self, timeout: float = T_JOIN_TIMEOUT):
        for pid in list(self.channels):
            self.send(pid, HELLO, b"{}")
        end = self.loop.time() + timeout
        while self.loop.time() < end:
            if all(p in self.hello_acked for p in self.channels):
                break
            await asyncio.sleep(0.02)
        for pid in [p for p in self.channels if p not in self.hello_acked]:
            self._note(f"handshake: no HELLO_ACK from peer {pid}; dropping it")
            self.remove_peer(pid)
        if self.channels:
            # RFC Section 10: Seed per-channel RTO from measured RTT via PING/PONG.
            await asyncio.gather(
                *(self.ping(pid, timeout=1.0) for pid in list(self.channels)),
                return_exceptions=True,
            )
        return sorted(self.channels)

    async def ping(self, peer_id: int, timeout: float = 1.0):
        ch = self.channels.get(peer_id)
        if ch is None or ch.failed:
            return None
        stamp = int(time.monotonic() * 1000)
        while stamp in self._pings:
            stamp += 1
        fut = self.loop.create_future()
        self._pings[stamp] = (peer_id, fut, self.loop.time())
        ch.send(PING, encode_payload(PING, {"sent_at_ms": stamp}))
        try:
            return await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            return None
        finally:
            self._pings.pop(stamp, None)

    def _on_pong(self, peer_id, decoded_or_bytes):
        if isinstance(decoded_or_bytes, (bytes, bytearray)):
            decoded = decode_payload(PONG, bytes(decoded_or_bytes))
        else:
            decoded = decoded_or_bytes
        stamp = decoded["echo_sent_at_ms"]
        entry = self._pings.get(stamp)
        if not entry or entry[0] != peer_id:
            return
        rtt = self.loop.time() - entry[2]
        ch = self.channels.get(peer_id)
        if ch:
            ch.update_rtt(rtt)
        if not entry[1].done():
            entry[1].set_result(rtt * 1000.0)

    def _sim_send(self, transport, data, addr):
        if transport is None or transport.is_closing():
            return
        if self.loss_rate and self.rng.random() < self.loss_rate:
            self.stats["sim_dropped"] += 1
            self._note(f"[SIM] dropped outgoing datagram to {addr}")
            return
        copies = 1
        if self.dup_rate and self.rng.random() < self.dup_rate:
            copies = 2
            self.stats["sim_duplicated"] += 1
        for _ in range(copies):
            lo, hi = self.delay_range
            delay = self.rng.uniform(lo, hi) if hi > 0 else 0.0
            if delay > 0:
                self.loop.call_later(delay, self._raw_sendto, transport, data, addr)
            else:
                self._raw_sendto(transport, data, addr)

    @staticmethod
    def _raw_sendto(transport, data, addr):
        if not transport.is_closing():
            transport.sendto(data, addr)

    def _note(self, text, *, force: bool = False):
        if self.verbose or force:
            print(f"[{self._ts()}] [P{self._me()}] {text}", file=self.out, flush=True)

    def set_verbose(self, enabled: bool) -> None:
        self.verbose = bool(enabled)
        self._note(f"verbose mode {'ENABLED' if self.verbose else 'DISABLED'}", force=True)

    def _me(self):
        return "?" if self.my_peer_id == LOBBY_SENTINEL else self.my_peer_id

    @staticmethod
    def _ts():
        t = time.time()
        return time.strftime("%H:%M:%S", time.localtime(t)) + f".{int((t % 1) * 1000):03d}"

    def _log_wire(self, direction, peer, mtype, flags, seq, ack, payload):
        if not self.verbose:
            return
        if mtype == BARE_ACK_TYPE and not self.log_acks:
            return
        arrow = "->" if direction == "SEND" else "<-"
        fl = "|".join(n for bit, n in ((FLAG_ACK, "ACK"), (FLAG_RETRANSMIT, "RTX")) if flags & bit) or "-"
        text = payload.decode("utf-8", "replace") if payload else ""
        if len(text) > 160:
            text = text[:157] + "..."
        who = f"peer {peer}" if peer != "LOBBY" else "LOBBY"
        print(f"[{self._ts()}] [P{self._me()}] {direction} {arrow} {who:<8} "
              f"{type_name(mtype):<16} seq={seq} ack={ack} flags={fl} {text}",
              file=self.out, flush=True)

    def close(self):
        for ch in self.channels.values():
            ch.close()
        for fut_entry in list(self._pings.values()):
            if not fut_entry[1].done():
                fut_entry[1].cancel()
        if self.game_transport:
            self.game_transport.close()
        self.close_lobby()
