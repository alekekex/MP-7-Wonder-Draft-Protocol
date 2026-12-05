import asyncio
import hashlib
from typing import Dict, List, Optional, Tuple

from game.game_state import Barrier, CardDatabase, GameState, ProtocolViolation, new_nonce, sha256_hex
from net.frame import DISCONNECT, ERROR, RING_CONFIRM, SEED_COMMIT, SEED_REVEAL


class _SeededPRNG:
    """Deterministic SHA-256 counter-mode PRNG seeded with the 32-byte ceremony seed."""

    def __init__(self, seed: bytes):
        self.seed = seed
        self.counter = 0

    def _next_uint64(self) -> int:
        digest = hashlib.sha256(self.seed + self.counter.to_bytes(8, "big")).digest()
        self.counter += 1
        return int.from_bytes(digest[:8], "big")

    def randbelow(self, n: int) -> int:
        if n <= 0:
            raise ValueError("n must be positive")
        limit = (1 << 64) - ((1 << 64) % n)
        while True:
            val = self._next_uint64()
            if val < limit:
                return val % n

    def shuffle(self, seq: List[str]) -> None:
        for i in range(len(seq) - 1, 0, -1):
            j = self.randbelow(i + 1)
            seq[i], seq[j] = seq[j], seq[i]


class CeremonyCoordinator:
    def __init__(self, node, my_peer_id: int, peer_ids: List[int], cards: CardDatabase,
                 starting_coins: int = 3, timeout: float = 10.0,
                 both_sides: bool = True, min_players: int = 3):
        self.node = node
        self.my_peer_id = my_peer_id
        self.peer_ids = sorted(peer_ids)
        self.cards = cards
        self.starting_coins = starting_coins
        self.timeout = timeout
        self.both_sides = both_sides
        self.min_players = min_players

        self.local_nonce: Optional[str] = None
        self.commits: Dict[int, str] = {}
        self.reveals: Dict[int, str] = {}
        self.confirms: Dict[int, Tuple[int, str, str]] = {}
        self.disqualified: set = set()

        self.commit_barrier: Optional[Barrier] = None
        self.reveal_barrier: Optional[Barrier] = None
        self.confirm_barrier: Optional[Barrier] = None
        self._prev_on_message = node.on_message

    def install(self) -> None:
        self._prev_on_message = self.node.on_message
        self.node.on_message = self._on_message

    def restore(self) -> None:
        self.node.on_message = self._prev_on_message

    def _wire_offender(self, peer_id: int) -> int:
        # Before seats are assigned, clamp 1-based peer_id into valid 0..6 seat range.
        return max(0, min(6, peer_id - 1))

    def _disqualify(self, peer_id: int, code: str, detail: str) -> None:
        if peer_id in self.disqualified:
            return
        self.disqualified.add(peer_id)
        try:
            self.node.broadcast(ERROR, {
                "code": code,
                "offending_peer": self._wire_offender(peer_id),
                "detail": detail,
            })
        except Exception:
            pass
        if self.commit_barrier:
            self.commit_barrier.remove(peer_id)
        if self.reveal_barrier:
            self.reveal_barrier.remove(peer_id)
        if self.confirm_barrier:
            self.confirm_barrier.remove(peer_id)

    def _on_message(self, peer_id: int, mtype: int, payload_bytes: bytes) -> None:
        from game.game_state import decode_json
        payload = decode_json(payload_bytes)
        if mtype == SEED_COMMIT:
            commitment = str(payload.get("commitment", ""))
            self.commits[peer_id] = commitment
            if self.commit_barrier:
                self.commit_barrier.add(peer_id)
        elif mtype == SEED_REVEAL:
            nonce = str(payload.get("nonce", ""))
            committed = self.commits.get(peer_id)
            if committed and sha256_hex(nonce) == committed:
                self.reveals[peer_id] = nonce
                if self.reveal_barrier:
                    self.reveal_barrier.add(peer_id)
            else:
                self._disqualify(
                    peer_id,
                    "COMMITMENT_MISMATCH",
                    f"SEED_REVEAL from peer {peer_id} does not match SEED_COMMIT",
                )
        elif mtype == RING_CONFIRM:
            seat = int(payload["seat"])
            board = str(payload["wonder_board"])
            side = str(payload["wonder_side"]).upper()
            self.confirms[peer_id] = (seat, board, side)
            if self.confirm_barrier:
                self.confirm_barrier.add(peer_id)
        elif mtype == ERROR:
            code = payload.get("code", "")
            detail = payload.get("detail", "")
            self.node._note(f"ceremony: received ERROR {code} from peer {peer_id}: {detail}")
        elif mtype == DISCONNECT:
            if "offending_peer" not in payload:
                self._disqualify(peer_id, "TIMEOUT", f"peer {peer_id} disconnected during ceremony")
        else:
            if self._prev_on_message == self.node._buffer_or_noop:
                self.node._early_messages.append((peer_id, mtype, payload_bytes))
            else:
                self._prev_on_message(peer_id, mtype, payload_bytes)

    async def _wait(self, barrier: Barrier) -> None:
        try:
            await asyncio.wait_for(asyncio.shield(barrier.future), timeout=self.timeout)
        except asyncio.TimeoutError:
            for missing_pid in sorted(barrier.missing()):
                self._disqualify(
                    missing_pid,
                    "TIMEOUT",
                    f"peer {missing_pid} missed ceremony barrier",
                )

    def _check_quorum(self, live: List[int]) -> List[int]:
        surviving = [p for p in live if p not in self.disqualified]
        if len(surviving) < self.min_players:
            try:
                self.node.broadcast(DISCONNECT, {"reason": "QUORUM_LOST"})
            except Exception:
                pass
            raise ProtocolViolation("TIMEOUT", "fewer than min_players remaining after ceremony barrier")
        return surviving

    async def run(self, wonder_pool: Optional[List[str]] = None) -> Tuple[GameState, Dict[int, Dict[int, List[str]]]]:
        loop = asyncio.get_running_loop()
        live = sorted(set(self.peer_ids) & (set(self.node.live_peers()) | {self.my_peer_id}))

        self.local_nonce = new_nonce()
        my_commit = sha256_hex(self.local_nonce)
        self.commits[self.my_peer_id] = my_commit
        self.commit_barrier = Barrier(loop, live)
        self.node.broadcast(SEED_COMMIT, {"commitment": my_commit})
        self.commit_barrier.add(self.my_peer_id)
        for pid in list(self.commits):
            if pid not in self.disqualified:
                self.commit_barrier.add(pid)
        for pid in list(self.disqualified):
            self.commit_barrier.remove(pid)
        await self._wait(self.commit_barrier)
        live = self._check_quorum(live)

        self.reveals[self.my_peer_id] = self.local_nonce
        self.reveal_barrier = Barrier(loop, live)
        self.node.broadcast(SEED_REVEAL, {"nonce": self.local_nonce})
        self.reveal_barrier.add(self.my_peer_id)
        for pid in list(self.reveals):
            if pid not in self.disqualified:
                self.reveal_barrier.add(pid)
        for pid in list(self.disqualified):
            self.reveal_barrier.remove(pid)
        await self._wait(self.reveal_barrier)
        live = self._check_quorum(live)

        # RFC 7.6 step 3: seed = SHA256(n_1 || n_2 || ... || n_k) in ascending Sender Peer ID order.
        seed_input = b"".join(bytes.fromhex(self.reveals[pid]) for pid in sorted(live))
        seed = hashlib.sha256(seed_input).digest()

        # RFC 7.6: Ring order by SHA256(seed || peer_id_byte) ascending.
        ring = sorted(live, key=lambda pid: hashlib.sha256(seed + bytes([pid])).digest())
        seats = {pid: idx for idx, pid in enumerate(ring)}
        my_seat = seats[self.my_peer_id]

        # RFC 7.6: Wonder board assignment by SHA256(seed || board_name) ascending.
        boards = sorted(
            list(wonder_pool or self.cards.wonders.keys()),
            key=lambda b: hashlib.sha256(seed + b.encode("utf-8")).digest(),
        )
        wonders: Dict[int, Dict[str, str]] = {}
        for idx, pid in enumerate(ring):
            board_name = boards[idx % len(boards)]
            if self.both_sides:
                low_bit = hashlib.sha256(seed + board_name.encode("utf-8") + b"side").digest()[-1] & 1
                side = "B" if low_bit else "A"
            else:
                side = "A"
            wonders[pid] = {"board": board_name, "side": side}

        my_w = wonders[self.my_peer_id]
        self.confirms[self.my_peer_id] = (my_seat, my_w["board"], my_w["side"])
        self.confirm_barrier = Barrier(loop, live)
        self.node.broadcast(RING_CONFIRM, {
            "seat": my_seat,
            "wonder_board": my_w["board"],
            "wonder_side": my_w["side"],
        })
        self.confirm_barrier.add(self.my_peer_id)
        for pid in list(self.confirms):
            if pid not in self.disqualified:
                self.confirm_barrier.add(pid)
        for pid in list(self.disqualified):
            self.confirm_barrier.remove(pid)
        await self._wait(self.confirm_barrier)
        live = self._check_quorum(live)

        for pid in live:
            expected = (seats[pid], wonders[pid]["board"], wonders[pid]["side"])
            if self.confirms.get(pid) != expected:
                try:
                    self.node.broadcast(ERROR, {
                        "code": "RING_MISMATCH",
                        "offending_peer": seats[pid],
                        "detail": f"RING_CONFIRM mismatch for peer {pid}",
                    })
                except Exception:
                    pass
                raise ProtocolViolation("RING_MISMATCH", f"RING_CONFIRM mismatch for peer {pid}", seats[pid])

        # RFC 7.6: Guild card selection: sort all 10 Guild cards by SHA256(seed || card_name) ascending, take k + 2.
        guild_pool = sorted(
            list(getattr(self.cards, "guilds", []) or []),
            key=lambda g: hashlib.sha256(seed + g.encode("utf-8")).digest(),
        )
        selected_guilds = guild_pool[: len(ring) + 2]

        rng = _SeededPRNG(seed)
        hands_by_age: Dict[int, Dict[int, List[str]]] = {}
        for age in (1, 2, 3):
            deck = self.cards.cards_for_age(age, len(ring))
            if age == 3 and selected_guilds:
                deck.extend(selected_guilds)
            rng.shuffle(deck)
            hands_by_age[age] = {
                pid: deck[i * 7 : (i + 1) * 7]
                for i, pid in enumerate(ring)
            }

        coins = {pid: self.starting_coins for pid in live}
        state = GameState(
            my_peer_id=self.my_peer_id,
            seat=my_seat,
            peer_ids=live,
            seats=seats,
            ring=ring,
            wonders=wonders,
            hand=list(hands_by_age[1][self.my_peer_id]),
            coins=coins,
            starting_coins=self.starting_coins,
        )
        return state, hands_by_age
