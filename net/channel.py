import asyncio
import collections
from dataclasses import dataclass

from net.frame import (BARE_ACK_TYPE, FLAG_ACK, FLAG_RETRANSMIT, HEADER_SIZE, MAX_DATAGRAM, UNRELIABLE_TYPES, pack)

@dataclass
class Timing:
    t_ack_delay: float = 0.05
    rto_init: float = 0.2
    rto_max: float = 3.2
    rto_min: float = 0.1
    retry_max: int = 6
    window: int = 4
    recv_window: int = 64

def _noop(*_a, **_k):
    pass

class Channel:
    def __init__(self, loop, session_id: bytes, my_id: int, peer_id: int,
                 send_raw, deliver, on_failed=None, timing: Timing = None, log=None):
        self.loop = loop
        self.session_id = session_id
        self.my_id = my_id
        self.peer_id = peer_id
        self.send_raw = send_raw
        self.deliver = deliver
        self.on_failed = on_failed or _noop
        self.timing = timing or Timing()
        self.log = log or _noop

        self.next_seq = 1
        self.unacked = collections.OrderedDict()
        self.pending = collections.deque()
        self.base_rto = self.timing.rto_init
        self.rto = self.base_rto
        self.timeouts = 0
        self._rto_handle = None
        self.srtt = None
        self.rttvar = None

        self.recv_next = 1
        self.recv_buf = {}
        self.last_ack_sent = 0
        self._ack_handle = None

        self.failed = False
        self.closed = False
        self.stats = collections.Counter()

    @property
    def ack_number(self) -> int:
        return self.recv_next - 1

    @property
    def in_flight(self) -> int:
        return len(self.unacked)

    def send(self, mtype: int, payload: bytes = b""):
        if self.failed or self.closed:
            self.stats["send_refused"] += 1
            return None
        if HEADER_SIZE + len(payload) > MAX_DATAGRAM:
            raise ValueError("payload too large for one datagram (1200-byte limit)")
        if mtype in UNRELIABLE_TYPES:
            data = pack(mtype, 0, self.session_id, self.my_id, 0, 0, payload)
            self.log("SEND", self.peer_id, mtype, 0, 0, 0, payload)
            self.send_raw(data)
            self.stats["unreliable_sent"] += 1
            return 0
        seq = self.next_seq
        self.next_seq += 1
        if len(self.unacked) < self.timing.window:
            self._transmit_new(seq, mtype, payload)
        else:
            self.pending.append((seq, mtype, payload))
            self.stats["queued"] += 1
        return seq

    def _transmit_new(self, seq, mtype, payload):
        self.unacked[seq] = (mtype, payload)
        self._emit(seq, mtype, payload, retransmit=False)
        self.stats["sent"] += 1
        if self._rto_handle is None:
            self._arm_rto()

    def _emit(self, seq, mtype, payload, retransmit):
        flags = FLAG_RETRANSMIT if retransmit else 0
        ack = self.ack_number
        if ack > 0:
            flags |= FLAG_ACK
            self.last_ack_sent = ack
            self._cancel_ack_timer()
        data = pack(mtype, flags, self.session_id, self.my_id, seq, ack, payload)
        self.log("SEND", self.peer_id, mtype, flags, seq, ack, payload)
        self.send_raw(data)

    def _arm_rto(self):
        self._cancel_rto()
        self._rto_handle = self.loop.call_later(self.rto, self._on_timeout)

    def _cancel_rto(self):
        if self._rto_handle is not None:
            self._rto_handle.cancel()
            self._rto_handle = None

    def _on_timeout(self):
        self._rto_handle = None
        if self.failed or self.closed or not self.unacked:
            return
        self.timeouts += 1
        self.stats["timeouts"] += 1
        if self.timeouts >= self.timing.retry_max:
            self._fail()
            return
        for seq, (mtype, payload) in list(self.unacked.items()):
            self.stats["retransmits"] += 1
            self._emit(seq, mtype, payload, retransmit=True)
        self.rto = min(self.rto * 2, self.timing.rto_max)
        self._arm_rto()

    def _fail(self):
        self.failed = True
        self.unacked.clear()
        self.pending.clear()
        self._cancel_rto()
        self.stats["failed"] += 1
        self.on_failed(self.peer_id)

    def update_rtt(self, rtt: float):
        t = self.timing
        if self.srtt is None:
            self.srtt, self.rttvar = rtt, rtt / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - rtt)
            self.srtt = 0.875 * self.srtt + 0.125 * rtt
        est = self.srtt + max(4 * self.rttvar, 0.01) + t.t_ack_delay
        self.base_rto = min(max(est, t.rto_min), t.rto_max)
        if self.timeouts == 0:
            self.rto = self.base_rto

    def handle(self, mtype, flags, seq, ack, payload):
        if self.closed:
            return
        if flags & FLAG_ACK:
            self._process_ack(ack)
        if mtype == BARE_ACK_TYPE:
            return
        if mtype in UNRELIABLE_TYPES:
            self._deliver(mtype, payload)
            return
        if seq == 0:
            self.stats["bad_seq"] += 1
            return

        if seq < self.recv_next:
            self.stats["duplicates"] += 1
            self._send_bare_ack()
        elif seq == self.recv_next:
            self.recv_next += 1
            self._deliver(mtype, payload)
            while self.recv_next in self.recv_buf:
                m, p = self.recv_buf.pop(self.recv_next)
                self.recv_next += 1
                self._deliver(m, p)
            if self.ack_number > self.last_ack_sent:
                self._schedule_ack()
        else:
            if seq < self.recv_next + self.timing.recv_window:
                if seq in self.recv_buf:
                    self.stats["duplicates"] += 1
                else:
                    self.recv_buf[seq] = (mtype, payload)
                    self.stats["buffered"] += 1
            self._send_bare_ack()

    def _deliver(self, mtype, payload):
        self.stats["delivered"] += 1
        try:
            self.deliver(self.peer_id, mtype, payload)
        except Exception:
            import traceback
            traceback.print_exc()

    def _process_ack(self, ack: int):
        if self.failed:
            return
        done = [s for s in self.unacked if s <= ack]
        if not done:
            return
        for s in done:
            del self.unacked[s]
        self.timeouts = 0
        self.rto = self.base_rto
        self._cancel_rto()
        while self.pending and len(self.unacked) < self.timing.window:
            seq, mtype, payload = self.pending.popleft()
            self._transmit_new(seq, mtype, payload)
        if self.unacked and self._rto_handle is None:
            self._arm_rto()

    def _schedule_ack(self):
        if self._ack_handle is None:
            self._ack_handle = self.loop.call_later(self.timing.t_ack_delay, self._ack_timer_fired)

    def _cancel_ack_timer(self):
        if self._ack_handle is not None:
            self._ack_handle.cancel()
            self._ack_handle = None

    def _ack_timer_fired(self):
        self._ack_handle = None
        if not self.closed and self.ack_number > self.last_ack_sent:
            self._send_bare_ack()

    def _send_bare_ack(self):
        if self.closed or self.ack_number == 0:
            return
        ack = self.ack_number
        self.last_ack_sent = ack
        self._cancel_ack_timer()
        data = pack(BARE_ACK_TYPE, FLAG_ACK, self.session_id, self.my_id, 0, ack, b"")
        self.stats["bare_acks"] += 1
        self.log("SEND", self.peer_id, BARE_ACK_TYPE, FLAG_ACK, 0, ack, b"")
        self.send_raw(data)

    def close(self):
        self.closed = True
        self._cancel_rto()
        self._cancel_ack_timer()
