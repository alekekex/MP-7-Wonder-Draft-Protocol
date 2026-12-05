import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass, field

from net.frame import DISCONNECT, ERROR

ERROR_CODES = ("COMMITMENT_MISMATCH", "RING_MISMATCH", "AGE_MISMATCH", "SCORE_MISMATCH", "MALFORMED_MESSAGE", "OUT_OF_PHASE", "TIMEOUT")
DISCONNECT_REASONS = ("USER_QUIT", "QUORUM_LOST", "PROTOCOL_VIOLATION", "TIMEOUT")

MIN_PLAYERS = 3
T_RESOURCE_TIMEOUT = 5.0

SINGLE_MISS_BARRIERS = ("SEED_COMMIT", "SEED_REVEAL", "SCORE_REPORT")
TURN_BARRIER = "CARD_COMMIT"
TURN_MISS_LIMIT = 2

@dataclass
class Incident:
    incident_id: str
    offender: int
    reporters: set = field(default_factory=set)
    tested: bool = False
    reported_by_me: bool = False
    resolved: bool = False
    created: float = field(default_factory=time.monotonic)

def channel_incident_id(offender: int) -> str:
    return hashlib.sha256(f"channel-failed:{offender}".encode()).hexdigest()[:16]

class FaultManager:
    def __init__(self, node, min_players: int = MIN_PLAYERS,
                 t_resource_timeout: float = T_RESOURCE_TIMEOUT,
                 announce_consensus_disconnect: bool = True,
                 disconnect_repeat: int = 2, incident_ttl: float = 120.0,
                 on_peer_disconnected=None, on_abort=None, on_error=None):
        self.node = node
        self.min_players = min_players
        self.t_resource = t_resource_timeout
        self.announce_consensus_disconnect = announce_consensus_disconnect
        self.disconnect_repeat = disconnect_repeat
        self.incident_ttl = incident_ttl
        self.on_peer_disconnected = on_peer_disconnected or (lambda pid, reason: None)
        self.on_abort = on_abort or (lambda reason: None)
        self.on_error = on_error or (lambda pid, err: None)

        self.incidents = {}
        self.disconnected = {}
        self.turn_misses = {}
        self.error_log = []
        self.aborted = False
        self.left = False
        self.seat_of = {}
        self.peer_of = {}
        self._tasks = set()
        self._last_malformed = {}

    def install(self):
        self._prev_on_message = self.node.on_message
        self._prev_on_failed = self.node.on_channel_failed
        self._prev_on_malformed = self.node.on_malformed
        self.node.on_message = self._route
        self.node.on_channel_failed = self._on_channel_failed
        self.node.on_malformed = self._on_malformed
        return self

    def set_seats(self, seat_of: dict):
        self.seat_of = dict(seat_of)
        self.peer_of = {s: p for p, s in seat_of.items()}

    def _w(self, peer_id):
        return self.seat_of.get(peer_id, peer_id)

    def _p(self, wire_value):
        return self.peer_of.get(wire_value, wire_value)

    @property
    def me(self):
        return self.node.my_peer_id

    @property
    def alive(self) -> set:
        return set(self.node.channels) | {self.me}

    def _log(self, text):
        self.node._note(f"[FAULT] {text}")

    def _spawn(self, coro):
        t = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    def _route(self, peer_id, mtype, payload):
        if mtype == ERROR:
            self.handle_error(peer_id, payload)
        elif mtype == DISCONNECT:
            self.handle_disconnect(peer_id, payload)
        else:
            self._prev_on_message(peer_id, mtype, payload)

    def report_violation(self, code: str, offending_peer: int, detail: str = "",
                         incident_id: str = None, disconnect: bool = False):
        if code not in ERROR_CODES:
            raise ValueError(f"unknown error code {code!r}; must be one of {ERROR_CODES}")
        msg = {"code": code, "offending_peer": self._w(offending_peer), "detail": str(detail)[:500]}
        if incident_id is not None:
            msg["incident_id"] = incident_id
        self.error_log.append((time.time(), "SENT", self.me, msg))
        self._log(f"ERROR {code} about peer {offending_peer}: {detail}")
        self.node.broadcast(ERROR, msg)
        if disconnect:
            self._mark_disconnected(offending_peer, "PROTOCOL_VIOLATION")

    def report_commitment_mismatch(self, peer_id, detail="reveal does not match commitment"):
        self.report_violation("COMMITMENT_MISMATCH", peer_id, detail)

    def report_ring_mismatch(self, peer_id, detail="RING_CONFIRM disagrees with local derivation"):
        self.report_violation("RING_MISMATCH", peer_id, detail)

    def report_age_mismatch(self, peer_id, detail="AGE_END shields disagree with Public Log"):
        self.report_violation("AGE_MISMATCH", peer_id, detail)

    def report_score_mismatch(self, peer_id, detail="SCORE_REPORT disagrees with local computation"):
        self.report_violation("SCORE_MISMATCH", peer_id, detail)

    def report_malformed(self, peer_id, detail="malformed message"):
        self.report_violation("MALFORMED_MESSAGE", peer_id, detail)

    def report_out_of_phase(self, peer_id, detail="message not valid in current phase"):
        self.report_violation("OUT_OF_PHASE", peer_id, detail)

    def handle_error(self, sender: int, payload: bytes):
        try:
            msg = json.loads(payload.decode("utf-8"))
            if not isinstance(msg, dict):
                raise ValueError("payload is not a JSON object")
            code = msg.get("code")
            if code not in ERROR_CODES:
                raise ValueError(f"unknown error code {code!r}")
            wire_off = msg.get("offending_peer")
            if isinstance(wire_off, bool) or not isinstance(wire_off, int):
                raise ValueError("offending_peer must be an integer")
            offender = self._p(wire_off)
            detail = msg.get("detail", "")
            iid = msg.get("incident_id")
            if iid is not None and not (isinstance(iid, str) and len(iid) == 16
                                        and all(c in "0123456789abcdef" for c in iid)):
                raise ValueError("incident_id must be 16 lowercase hex characters")
        except Exception as e:
            self._log(f"ignored malformed ERROR from peer {sender}: {e}")
            return
        self.error_log.append((time.time(), "RECV", sender, msg))
        self._log(f"received ERROR {code} from peer {sender}: offending={offender} "
                  f"incident={iid} detail={detail!r}")
        try:
            self.on_error(sender, dict(msg, offending_peer=offender))
        except Exception:
            import traceback
            traceback.print_exc()
        if code == "TIMEOUT" and iid is not None:
            self._on_timeout_report(sender, offender, iid)

    def report_resource_timeout(self, offender: int, detail: str = "RESOURCE_OFFER timeout"):
        iid = os.urandom(8).hex()
        inc = Incident(iid, offender, tested=True)
        self.incidents[iid] = inc
        self._announce(inc, detail)
        self._check_consensus(inc)
        return iid

    def _announce(self, inc: Incident, detail: str):
        if inc.reported_by_me:
            return
        inc.reported_by_me = True
        inc.reporters.add(self.me)
        self.report_violation("TIMEOUT", inc.offender, detail, incident_id=inc.incident_id)

    def _on_timeout_report(self, sender, offender, iid):
        if offender == self.me:
            self._log(f"peer {sender} reports that I (peer {self.me}) timed out; not corroborating")
            return
        if offender not in self.alive or sender not in self.alive:
            return
        self._expire_incidents()
        inc = self.incidents.get(iid)
        if inc is None:
            inc = self.incidents[iid] = Incident(iid, offender)
        elif inc.offender != offender:
            self._log(f"incident {iid} names a different offender; ignoring")
            return
        inc.reporters.add(sender)
        if not inc.tested:
            inc.tested = True
            self._spawn(self._corroborate(inc))
        self._check_consensus(inc)

    async def _corroborate(self, inc: Incident):
        for attempt in (1, 2):
            if inc.offender not in self.alive or inc.resolved:
                return
            rtt = await self.node.ping(inc.offender, timeout=self.t_resource)
            if rtt is not None:
                self._log(f"peer {inc.offender} answered my PING ({rtt:.1f} ms): NOT corroborating "
                          f"incident {inc.incident_id}")
                return
            self._log(f"no PONG from peer {inc.offender} (attempt {attempt}/2)")
        if inc.offender in self.alive and not inc.resolved:
            self._announce(inc, f"no PONG from peer {inc.offender} after 2 attempts")
            self._check_consensus(inc)

    def _on_channel_failed(self, peer_id):
        if self._prev_on_failed:
            self._prev_on_failed(peer_id)
        if peer_id == self.me or peer_id not in self.alive:
            return
        iid = channel_incident_id(peer_id)
        inc = self.incidents.get(iid)
        if inc is None:
            inc = self.incidents[iid] = Incident(iid, peer_id)
        inc.tested = True
        self._announce(inc, f"RETRY_MAX exceeded on my channel to peer {peer_id}")
        self._check_consensus(inc)

    def _check_consensus(self, inc: Incident):
        if inc.resolved or inc.offender not in self.alive:
            return
        required = self.alive - {inc.offender}
        if required <= inc.reporters:
            inc.resolved = True
            self._log(f"CONSENSUS on incident {inc.incident_id}: all {len(required)} other live peers "
                      f"corroborated; peer {inc.offender} is DISCONNECTED")
            self._mark_disconnected(inc.offender, "TIMEOUT", via_consensus=True)

    def _expire_incidents(self):
        now = time.monotonic()
        for iid in [i for i, inc in self.incidents.items() if now - inc.created > self.incident_ttl]:
            del self.incidents[iid]

    def barrier_missed(self, peer_id: int, barrier: str, detail: str = "") -> bool:
        if peer_id == self.me or peer_id in self.disconnected:
            return False
        if barrier in SINGLE_MISS_BARRIERS:
            drop = True
        elif barrier == TURN_BARRIER:
            n = self.turn_misses[peer_id] = self.turn_misses.get(peer_id, 0) + 1
            self._log(f"peer {peer_id} missed CARD_COMMIT barrier ({n}/{TURN_MISS_LIMIT})")
            drop = n >= TURN_MISS_LIMIT
        else:
            raise ValueError(f"unknown barrier {barrier!r}")
        if drop:
            self.report_violation("TIMEOUT", peer_id, detail or f"missed {barrier} barrier")
            self._mark_disconnected(peer_id, "TIMEOUT")
        return drop

    def barrier_ok(self, peer_id: int):
        self.turn_misses.pop(peer_id, None)

    def seed_reveal_mismatch(self, peer_id: int):
        self.report_violation("COMMITMENT_MISMATCH", peer_id,
                              "SEED_REVEAL does not verify against SEED_COMMIT")
        self._mark_disconnected(peer_id, "PROTOCOL_VIOLATION")

    def _mark_disconnected(self, peer_id: int, reason: str, via_consensus: bool = False):
        if peer_id == self.me or peer_id in self.disconnected:
            return
        self.disconnected[peer_id] = reason
        self.node.remove_peer(peer_id)
        self.turn_misses.pop(peer_id, None)
        self._log(f"peer {peer_id} marked DISCONNECTED ({reason}); live peers now {sorted(self.alive)}")
        if via_consensus and self.announce_consensus_disconnect:
            self._broadcast_disconnect({"reason": reason, "offending_peer": self._w(peer_id)}, repeat=1)
        try:
            self.on_peer_disconnected(peer_id, reason)
        except Exception:
            import traceback
            traceback.print_exc()
        for inc in list(self.incidents.values()):
            if inc.offender == peer_id:
                del self.incidents[inc.incident_id]
            else:
                inc.reporters.discard(peer_id)
                self._check_consensus(inc)
        if len(self.alive) < self.min_players:
            self.abort("QUORUM_LOST")

    def _broadcast_disconnect(self, payload: dict, repeat: int):
        for _ in range(max(1, repeat)):
            self.node.broadcast(DISCONNECT, payload)

    def abort(self, reason: str = "QUORUM_LOST"):
        if self.aborted:
            return
        self.aborted = True
        self._log(f"SESSION ABORTED: {reason}")
        self._broadcast_disconnect({"reason": reason}, self.disconnect_repeat)
        self.on_abort(reason)

    def check_join_quorum(self) -> bool:
        if len(self.alive) < self.min_players:
            self.abort("QUORUM_LOST")
            return False
        return True

    def leave(self, reason: str = "USER_QUIT"):
        if self.left:
            return
        self.left = True
        self._broadcast_disconnect({"reason": reason}, self.disconnect_repeat)

    def handle_disconnect(self, sender: int, payload: bytes):
        try:
            msg = json.loads(payload.decode("utf-8"))
            if not isinstance(msg, dict) or msg.get("reason") not in DISCONNECT_REASONS:
                raise ValueError("bad DISCONNECT payload")
        except Exception as e:
            self._log(f"ignored malformed DISCONNECT from peer {sender}: {e}")
            return
        if "offending_peer" in msg:
            self._log(f"peer {sender} announced consensus disconnect of {msg['offending_peer']} "
                      f"({msg['reason']}); waiting for my own corroboration")
            return
        self._log(f"peer {sender} sent DISCONNECT ({msg['reason']})")
        self._mark_disconnected(sender, msg["reason"])

    def _on_malformed(self, addr, reason, raw):
        if self._prev_on_malformed:
            self._prev_on_malformed(addr, reason, raw)
        peer = next((p for p, a in self.node.peer_addrs.items()
                     if (a[0] == addr[0] or a[0] in ("0.0.0.0", "")) and a[1] == addr[1]), None)
        now = time.monotonic()
        if peer is None or now - self._last_malformed.get(peer, 0) < 1.0:
            return                       
        self._last_malformed[peer] = now
        self.report_malformed(peer, reason)

    def close(self):
        for t in list(self._tasks):
            t.cancel()
