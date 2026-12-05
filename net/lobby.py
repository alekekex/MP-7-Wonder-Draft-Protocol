import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

from net.frame import (
    DISCONNECT,
    LOBBY_LEAVE,
    LOBBY_PRESENCE,
    LOBBY_START_ACK,
    LOBBY_START_VOTE,
    MalformedMessage,
)
from net.message import decode_payload


@dataclass
class LobbyPeer:
    lobby_peer_id: str
    display_name: str
    host: str
    port: int
    last_seen: float


class LobbyManager:
    def __init__(self, node, lobby_peer_id: str, display_name: str,
                 advertise_host: str, advertise_port: int,
                 min_players: int = 3, max_players: int = 7,
                 presence_interval: float = 2.0, peer_ttl: float = 6.0,
                 quiet_interval: float = 3.0, lobby_timeout: float = 120.0):
        self.node = node
        self.lobby_peer_id = lobby_peer_id
        self.display_name = display_name
        self.advertise_host = advertise_host
        self.advertise_port = advertise_port
        self.min_players = min_players
        self.max_players = max_players
        self.presence_interval = presence_interval
        self.peer_ttl = peer_ttl
        self.quiet_interval = quiet_interval
        self.lobby_timeout = lobby_timeout

        self.peers: Dict[str, LobbyPeer] = {}
        self._known_addrs: Dict[str, Tuple[str, int]] = {}
        self._addr_to_pids: Dict[Tuple[str, int], Set[str]] = {}
        self.voted_roster: Optional[List[str]] = None
        self.acked_roster_hash: Optional[str] = None
        self._acks_received: Set[str] = set()
        self._last_roster_change: float = 0.0
        self._vote_sent_at: Optional[float] = None
        self._roster_ready = asyncio.Event()
        self._hb_task: Optional[asyncio.Task] = None
        self._prev_on_lobby = node.on_lobby

    @staticmethod
    def roster_hash(participants: List[str]) -> str:
        canonical = json.dumps(sorted(participants), separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def current_roster(self) -> List[str]:
        return sorted({self.lobby_peer_id} | set(self.peers.keys()))

    def install(self) -> None:
        self._prev_on_lobby = self.node.on_lobby
        self.node.on_lobby = self._handle_lobby

    def _on_roster_changed(self) -> None:
        self._last_roster_change = self.node.loop.time()
        if self.voted_roster is not None and self.voted_roster != self.current_roster():
            self.voted_roster = None
            self.acked_roster_hash = None
            self._acks_received.clear()
            self._vote_sent_at = None

    def _handle_lobby(self, mtype: int, payload_bytes: bytes, addr: Tuple[str, int]) -> None:
        try:
            payload = decode_payload(mtype, payload_bytes)
        except MalformedMessage as exc:
            self.node._note(f"lobby: bad payload from {addr}: {exc}")
            return

        if mtype == LOBBY_PRESENCE:
            pid = payload["lobby_peer_id"]
            if pid == self.lobby_peer_id:
                return
            host = payload["host"] if payload["host"] not in ("0.0.0.0", "") else addr[0]
            port = payload["port"]
            is_new = pid not in self.peers
            self.peers[pid] = LobbyPeer(
                lobby_peer_id=pid,
                display_name=payload["display_name"],
                host=host,
                port=port,
                last_seen=self.node.loop.time(),
            )
            self._known_addrs[pid] = (host, port)
            self._addr_to_pids.setdefault(addr, set()).add(pid)
            if is_new:
                self._on_roster_changed()
        elif mtype == LOBBY_LEAVE:
            pid = payload["lobby_peer_id"]
            if pid != self.lobby_peer_id and self.peers.pop(pid, None) is not None:
                self._on_roster_changed()
        elif mtype == LOBBY_START_VOTE:
            participants = sorted(set(payload["participants"]))
            my_roster = self.current_roster()
            # RFC 7.4: Only ACK if our own roster is identical to the proposed participants list.
            if participants == my_roster and self.min_players <= len(participants) <= self.max_players:
                now = self.node.loop.time()
                h = self.roster_hash(participants)
                if self.voted_roster != participants:
                    self.voted_roster = participants
                    self.acked_roster_hash = h
                    self._acks_received = {self.lobby_peer_id}
                    self.node.send_lobby(LOBBY_START_ACK, {"participants_hash": h})
                elif (
                    addr in self._addr_to_pids
                    or addr[1] != self.node.lobby_port
                    or self._vote_sent_at is None
                    or (now - self._vote_sent_at) >= 0.2
                ):
                    # Re-broadcast ACK when seeing another peer's vote or a re-proposal,
                    # skipping only our own immediate self-loopback echo.
                    self.node.send_lobby(LOBBY_START_ACK, {"participants_hash": h})
                self._check_quorum()
        elif mtype == LOBBY_START_ACK:
            if self.voted_roster is not None:
                expected_hash = self.roster_hash(self.voted_roster)
                if payload["participants_hash"] == expected_hash:
                    self.acked_roster_hash = expected_hash
                    candidates = [
                        p for p in sorted(self._addr_to_pids.get(addr, ()))
                        if p in self.voted_roster and p != self.lobby_peer_id
                    ]
                    if len(candidates) == 1:
                        self._acks_received.add(candidates[0])
                    elif len(candidates) > 1:
                        # Fallback only when multiple *other* peers share an address (e.g. 127.0.0.1:7777).
                        unacked = [p for p in candidates if p not in self._acks_received]
                        if unacked:
                            self._acks_received.add(unacked[0])
                    self._check_quorum()

        if self._prev_on_lobby:
            self._prev_on_lobby(mtype, payload_bytes, addr)

    def _check_quorum(self) -> None:
        if self.voted_roster is not None and set(self.voted_roster) <= self._acks_received:
            self._roster_ready.set()

    async def _heartbeat_loop(self) -> None:
        while True:
            now = self.node.loop.time()
            stale = [k for k, p in self.peers.items() if now - p.last_seen > self.peer_ttl]
            for k in stale:
                del self.peers[k]
            if stale:
                self._on_roster_changed()
            self.node.send_lobby(LOBBY_PRESENCE, {
                "lobby_peer_id": self.lobby_peer_id,
                "display_name": self.display_name,
                "host": self.advertise_host,
                "port": self.advertise_port,
            })
            await asyncio.sleep(self.presence_interval)

    def propose_start(self, *, force: bool = False) -> List[str]:
        roster = self.current_roster()
        if len(roster) > self.max_players:
            roster = roster[: self.max_players]
        if not (self.min_players <= len(roster) <= self.max_players):
            raise RuntimeError(f"need {self.min_players}-{self.max_players} peers to start, have {len(roster)}")
        h = self.roster_hash(roster)
        if self.voted_roster != roster:
            self.voted_roster = roster
            self.acked_roster_hash = h
            self._acks_received = {self.lobby_peer_id}
        self._vote_sent_at = self.node.loop.time()
        self.node.send_lobby(LOBBY_START_VOTE, {"participants": roster})
        self.node.send_lobby(LOBBY_START_ACK, {"participants_hash": h})
        self._check_quorum()
        return roster

    async def wait_for_session(self, auto_vote_at: Optional[int] = None,
                               timeout: Optional[float] = None) -> Tuple[int, List[int], Dict[int, Tuple[str, int]]]:
        self.install()
        effective_timeout = self.lobby_timeout if timeout is None else timeout
        self._last_roster_change = self.node.loop.time()
        start_time = self._last_roster_change
        self._hb_task = asyncio.create_task(self._heartbeat_loop())
        forced_sent = False
        try:
            while not self._roster_ready.is_set():
                now = self.node.loop.time()
                roster = self.current_roster()

                if now - start_time >= effective_timeout:
                    if not forced_sent and len(roster) >= self.min_players:
                        forced_sent = True
                        self.node._note("lobby: T_LOBBY_TIMEOUT reached; sending final forced LOBBY_START_VOTE")
                        self.propose_start(force=True)
                        try:
                            await asyncio.wait_for(self._roster_ready.wait(), timeout=self.quiet_interval)
                        except asyncio.TimeoutError:
                            raise RuntimeError("lobby timed out without full LOBBY_START_ACK agreement")
                        break
                    raise RuntimeError("lobby timed out: not enough players found")

                if self.min_players <= len(roster) <= self.max_players:
                    if auto_vote_at is not None and len(roster) >= auto_vote_at and self.voted_roster is None:
                        self.propose_start()
                    elif self.voted_roster is None and (now - self._last_roster_change) >= self.quiet_interval:
                        self.propose_start()
                    elif (
                        self.voted_roster is not None
                        and self._vote_sent_at is not None
                        and (now - self._vote_sent_at) >= self.quiet_interval
                    ):
                        # RFC 7.4: Re-broadcast LOBBY_START_VOTE if ACKs not yet collected.
                        self.propose_start()

                await asyncio.sleep(0.1)

            # Brief grace window so peers on the wire can process our final ACK.
            await asyncio.sleep(0.25)
        except BaseException:
            # RFC 7.3: Broadcast LOBBY_LEAVE when stopping seeking (including Ctrl+C / task cancel).
            try:
                self.node.send_lobby(LOBBY_LEAVE, {"lobby_peer_id": self.lobby_peer_id})
            except Exception:
                pass
            raise
        finally:
            if self._hb_task:
                self._hb_task.cancel()
                try:
                    await self._hb_task
                except asyncio.CancelledError:
                    pass
            self.node.close_lobby()

        roster = self.voted_roster or self.current_roster()
        peer_ids = list(range(1, len(roster) + 1))
        my_peer_id = roster.index(self.lobby_peer_id) + 1
        self.node.set_my_peer_id(my_peer_id)

        other_ids = [lid for lid in roster if lid != self.lobby_peer_id]
        deadline = self.node.loop.time() + 2.0
        while self.node.loop.time() < deadline:
            if all(lid in self.peers or lid in self._known_addrs for lid in other_ids):
                break
            await asyncio.sleep(0.05)

        addrs: Dict[int, Tuple[str, int]] = {}
        for idx, lobby_id in enumerate(roster, start=1):
            if idx == my_peer_id:
                continue
            if lobby_id in self.peers:
                lp = self.peers[lobby_id]
                host, port = lp.host, lp.port
            elif lobby_id in self._known_addrs:
                host, port = self._known_addrs[lobby_id]
            else:
                raise RuntimeError(f"missing address for roster peer {lobby_id}")
            addrs[idx] = (host, port)
            self.node.add_peer(idx, (host, port))

        connected = await self.node.handshake()
        if len(connected) + 1 < self.min_players:
            try:
                self.node.broadcast(DISCONNECT, {"reason": "QUORUM_LOST"})
            except Exception:
                pass
            raise RuntimeError("fewer than min_players completed HELLO handshake")
        surviving_peer_ids = sorted(set(connected) | {my_peer_id})
        addrs = {pid: addr for pid, addr in addrs.items() if pid in surviving_peer_ids}
        return my_peer_id, surviving_peer_ids, addrs
