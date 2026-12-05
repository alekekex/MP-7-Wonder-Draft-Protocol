import hashlib
import json
import secrets
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple


ACTIONS = ("BUILD", "WONDER_STAGE", "DISCARD")
RESOURCES = ("WOOD", "ORE", "CLAY", "STONE", "GLASS", "PAPYRUS", "TEXTILE")
RAW_RESOURCES = ("WOOD", "ORE", "CLAY", "STONE")
MANUFACTURED_GOODS = ("GLASS", "PAPYRUS", "TEXTILE")
SCIENCE_SYMBOLS = ("TABLET", "COMPASS", "GEAR")
COIN_KEY = "COINS"


class ProtocolViolation(Exception):
    def __init__(self, code: str, detail: str, offending_peer: Optional[int] = None,
                 incident_id: Optional[str] = None):
        super().__init__(detail)
        self.code = code
        self.detail = detail
        self.offending_peer = offending_peer
        self.incident_id = incident_id


class TurnTimeout(Exception):
    pass


@dataclass(frozen=True)
class GameTimings:
    t_turn_timeout: float = 8.0
    t_resource_timeout: float = 5.0
    t_score_timeout: float = 10.0
    t_age_end_timeout: float = 10.0


@dataclass(frozen=True)
class PublicEvent:
    source: int
    age: int
    turn: int
    kind: str
    payload: Dict[str, Any] = field(default_factory=dict)

    def sort_key(self) -> Tuple[Any, ...]:
        return (
            self.age,
            self.turn,
            EVENT_KIND_ORDER.get(self.kind, 99),
            self.source,
            json.dumps(self.payload, sort_keys=True, separators=(",", ":")),
        )


EVENT_KIND_ORDER = {
    "RESOURCE_BUY": 0,
    "ACTION_ANNOUNCE": 1,
    "AGE_END": 2,
    "MILITARY": 3,
    "SCORE_REPORT": 4,
}


class Barrier:
    def __init__(self, loop, expected: Iterable[int]):
        self.loop = loop
        self.expected: Set[int] = set(expected)
        self.received: Set[int] = set()
        self.future = loop.create_future()
        if not self.expected:
            self.complete()

    def add(self, peer_id: int) -> None:
        if peer_id not in self.expected:
            return
        self.received.add(peer_id)
        self._check()

    def remove(self, peer_id: int) -> None:
        self.expected.discard(peer_id)
        self.received.discard(peer_id)
        self._check()

    def missing(self) -> Set[int]:
        return self.expected - self.received

    def complete(self) -> None:
        if not self.future.done():
            self.future.set_result(True)

    def _check(self) -> None:
        if self.expected and self.expected <= self.received:
            self.complete()


class CardDatabase:
    def __init__(self, cards: Optional[Dict[str, Dict[str, Any]]] = None,
                 wonders: Optional[Dict[str, Dict[str, Any]]] = None,
                 deck_counts: Optional[Dict[int, Dict[str, Any]]] = None,
                 guilds: Optional[Sequence[str]] = None):
        self.cards: Dict[str, Dict[str, Any]] = dict(cards or {})
        self.wonders: Dict[str, Dict[str, Any]] = dict(wonders or {})
        self.deck_counts: Dict[int, Dict[str, Any]] = dict(deck_counts or {})
        self.guilds: List[str] = list(guilds or [])

    def _card(self, card_id: str) -> Dict[str, Any]:
        try:
            return self.cards[card_id]
        except KeyError:
            raise KeyError(f"unknown card_id: {card_id}")

    @staticmethod
    def _call_or_value(value: Any, *args: Any) -> Any:
        return value(*args) if callable(value) else value

    def color(self, card_id: str) -> str:
        return str(self._card(card_id).get("color", "")).upper()

    def cost(self, card_id: str) -> Dict[str, int]:
        raw = self._card(card_id).get("cost", {}) or {}
        return {str(k).upper(): int(v) for k, v in raw.items()}

    def produces(self, card_id: str) -> Dict[str, int]:
        raw = self._card(card_id).get("produces", self._card(card_id).get("production", {})) or {}
        return {str(k).upper(): int(v) for k, v in raw.items()}

    def production_choices(self, card_id: str) -> List[str]:
        raw = self._card(card_id).get("production_choices", []) or []
        return [str(r).upper() for r in raw]

    def is_sellable(self, card_id: str) -> bool:
        return bool(self._card(card_id).get("sellable", True))

    def resources(self) -> List[str]:
        return list(RESOURCES)

    def shields(self, card_id: str) -> int:
        return int(self._call_or_value(self._card(card_id).get("shields", 0)))

    def victory_points(self, card_id: str, state: "GameState" = None,
                       peer_id: Optional[int] = None) -> int:
        rec = self._card(card_id)
        value = rec.get("vp", rec.get("victory_points", 0))
        return int(self._call_or_value(value, state, peer_id))

    def civilian_points(self, card_id: str) -> int:
        rec = self._card(card_id)
        value = rec.get("civilian_vp", rec.get("vp", rec.get("victory_points", 0)))
        return int(self._call_or_value(value))

    def coin_effect(self, card_id: str, state: "GameState" = None,
                    peer_id: Optional[int] = None) -> int:
        rec = self._card(card_id)
        value = rec.get("coin_effect", rec.get("coins", 0))
        return int(self._call_or_value(value, state, peer_id))

    def science_symbol(self, card_id: str) -> Optional[str]:
        rec = self._card(card_id)
        value = rec.get("science", rec.get("symbol"))
        if value is None:
            return None
        value = self._call_or_value(value)
        return None if value is None else str(value).upper()

    def chain_from(self, card_id: str) -> List[str]:
        rec = self._card(card_id)
        value = rec.get("chain_from", rec.get("chain", [])) or []
        return [str(v) for v in self._call_or_value(value)]

    def enables_free_build_of(self, card_id: str) -> List[str]:
        rec = self._card(card_id)
        value = rec.get("enables_free_build_of", []) or []
        return [str(v) for v in self._call_or_value(value)]

    def cards_for_age(self, age: int, player_count: int) -> List[str]:
        table = self.deck_counts.get(age)
        if table is None:
            raise KeyError(f"no deck counts for age {age}")
        cards: List[str] = []
        for card_id, counts in table.items():
            count = counts.get(player_count, 0) if isinstance(counts, dict) else int(counts)
            cards.extend([card_id] * int(count))
        return cards

    def _wonder(self, board: str, side: str) -> Dict[str, Any]:
        key = board
        entry = self.wonders.get(key)
        if entry is None:
            lowered = {k.lower(): v for k, v in self.wonders.items()}
            entry = lowered.get(board.lower())
        if entry is None:
            raise KeyError(f"unknown wonder board: {board}")
        sides = entry.get("sides", entry)
        if isinstance(sides, dict) and side in sides:
            return dict(sides[side])
        if isinstance(sides, dict) and lowered_key(side) in {str(k).lower(): k for k in sides}:
            return dict(sides[{str(k).lower(): k for k in sides}[lowered_key(side)]])
        return dict(entry)

    def starting_resource(self, board: str, side: str) -> Dict[str, int]:
        raw = self._wonder(board, side).get("starting_resource", {}) or {}
        return {str(k).upper(): int(v) for k, v in raw.items()}

    def wonder_stage(self, board: str, side: str, stage_index: int) -> Dict[str, Any]:
        stages = self._wonder(board, side).get("stages", []) or []
        if stage_index < 1 or stage_index > len(stages):
            return {}
        return dict(stages[stage_index - 1])

    def wonder_stage_cost(self, board: str, side: str, stage_index: int) -> Dict[str, int]:
        stage = self.wonder_stage(board, side, stage_index)
        raw = stage.get("cost", {}) or {}
        if isinstance(raw, str):
            return {raw.upper(): 1}
        return {str(k).upper(): int(v) for k, v in raw.items()}

    def wonder_stage_vp(self, board: str, side: str, stage_index: int) -> int:
        stage = self.wonder_stage(board, side, stage_index)
        return int(self._call_or_value(stage.get("vp", 0)))

    def wonder_stage_shields(self, board: str, side: str, stage_index: int) -> int:
        stage = self.wonder_stage(board, side, stage_index)
        return int(self._call_or_value(stage.get("shields", 0)))

    def wonder_stage_coins(self, board: str, side: str, stage_index: int) -> int:
        stage = self.wonder_stage(board, side, stage_index)
        return int(self._call_or_value(stage.get("coins", 0)))

    def wonder_stage_production(self, board: str, side: str, stage_index: int) -> Dict[str, int]:
        stage = self.wonder_stage(board, side, stage_index)
        raw = stage.get("produces", stage.get("resource", {})) or {}
        if isinstance(raw, str):
            return {raw.upper(): 1}
        return {str(k).upper(): int(v) for k, v in raw.items()}

    def wonder_stage_production_choices(self, board: str, side: str, stage_index: int) -> List[str]:
        stage = self.wonder_stage(board, side, stage_index)
        raw = stage.get("production_choices", []) or []
        return [str(r).upper() for r in raw]

    def wonder_stage_science(self, board: str, side: str, stage_index: int) -> Optional[str]:
        stage = self.wonder_stage(board, side, stage_index)
        val = stage.get("science")
        return None if val is None else str(val).upper()


def lowered_key(value: str) -> str:
    return str(value).lower()


class GameState:
    def __init__(self, my_peer_id: int, seat: int, peer_ids: Sequence[int],
                 seats: Optional[Dict[int, int]] = None, ring: Optional[Sequence[int]] = None,
                 wonders: Optional[Dict[int, Dict[str, str]]] = None,
                 hand: Optional[Sequence[str]] = None,
                 coins: Optional[Dict[int, int]] = None,
                 starting_coins: int = 3):
        self.my_peer_id = my_peer_id
        self.seat = seat
        self.peer_ids = list(peer_ids)
        self.seats = dict(seats) if seats is not None else {p: i for i, p in enumerate(self.peer_ids)}
        self.ring = list(ring) if ring is not None else list(self.peer_ids)
        if len(self.ring) != len(self.peer_ids):
            raise ValueError("ring length must match peer count")
        self.wonders = dict(wonders or {})
        self.hand: List[str] = list(hand or [])
        self.coins = dict(coins or {})
        self.starting_coins = starting_coins
        self.age = 0
        self.turn = 0
        self.failed: Set[int] = set()
        self.disconnected: Set[int] = set()
        self.public_events: List[PublicEvent] = []

    def is_live(self, peer_id: int) -> bool:
        return peer_id in self.peer_ids and peer_id not in self.failed and peer_id not in self.disconnected

    def live_peers(self) -> List[int]:
        return sorted(p for p in self.peer_ids if self.is_live(p))

    def peer_at_seat(self, seat: int) -> int:
        return self.ring[seat % len(self.ring)]

    def seat_of(self, peer_id: int) -> int:
        return self.seats[peer_id]

    def left_neighbor(self, peer_id: int) -> int:
        return self.peer_at_seat(self.seat_of(peer_id) - 1)

    def right_neighbor(self, peer_id: int) -> int:
        return self.peer_at_seat(self.seat_of(peer_id) + 1)

    def active_neighbor(self, peer_id: int, direction: str) -> Optional[int]:
        step = -1 if direction == "left" else 1
        count = len(self.ring)
        start = self.seat_of(peer_id)
        for offset in range(1, count):
            candidate = self.peer_at_seat(start + step * offset)
            if candidate != peer_id and self.is_live(candidate):
                return candidate
        return None

    def neighbors(self, peer_id: int) -> Tuple[Optional[int], Optional[int]]:
        return self.active_neighbor(peer_id, "left"), self.active_neighbor(peer_id, "right")

    def mark_failed(self, peer_id: int) -> None:
        self.failed.add(peer_id)

    def mark_gone(self, peer_id: int) -> None:
        self.disconnected.add(peer_id)
        self.failed.discard(peer_id)

    def append_public(self, kind: str, source: int, age: int, turn: int,
                      payload: Optional[Dict[str, Any]] = None) -> PublicEvent:
        event = PublicEvent(source=source, age=age, turn=turn, kind=kind,
                            payload=dict(payload or {}))
        self.public_events.append(event)
        return event

    def public_events_sorted(self, kinds: Optional[Iterable[str]] = None) -> List[PublicEvent]:
        wanted = set(kinds) if kinds is not None else None
        events = [e for e in self.public_events if wanted is None or e.kind in wanted]
        return sorted(events, key=lambda e: e.sort_key())

    def clone_with_events(self, events: Iterable[PublicEvent]) -> "GameState":
        snap = GameState(
            my_peer_id=self.my_peer_id,
            seat=self.seat,
            peer_ids=self.peer_ids,
            seats=self.seats,
            ring=self.ring,
            wonders=self.wonders,
            coins=self.coins,
            starting_coins=self.starting_coins,
        )
        snap.age = self.age
        snap.turn = self.turn
        snap.failed = set(self.failed)
        snap.disconnected = set(self.disconnected)
        snap.public_events = list(events)
        return snap

    def tableau(self, peer_id: int) -> List[str]:
        events = [e for e in self.public_events_sorted({"ACTION_ANNOUNCE"})
                  if e.source == peer_id and e.payload.get("action") == "BUILD"]
        return [str(e.payload["card_id"]) for e in events if "card_id" in e.payload]

    def wonder_stages(self, peer_id: int) -> List[int]:
        events = [e for e in self.public_events_sorted({"ACTION_ANNOUNCE"})
                  if e.source == peer_id and e.payload.get("action") == "WONDER_STAGE"]
        return [int(e.payload["stage_index"]) for e in events if "stage_index" in e.payload]

    def shields(self, peer_id: int, cards: CardDatabase) -> int:
        board = self.wonders.get(peer_id, {})
        name = str(board.get("board", ""))
        side = str(board.get("side", "A"))
        total = sum(cards.shields(card_id) for card_id in self.tableau(peer_id))
        for stage in self.wonder_stages(peer_id):
            if name:
                total += cards.wonder_stage_shields(name, side, stage)
        return total

    def production(self, peer_id: int, cards: CardDatabase, sellable_only: bool = False) -> Counter:
        produced: Counter = Counter()
        board = self.wonders.get(peer_id, {})
        name = str(board.get("board", ""))
        side = str(board.get("side", "A"))
        if name:
            produced.update(cards.starting_resource(name, side))
        for card_id in self.tableau(peer_id):
            if sellable_only and not cards.is_sellable(card_id):
                continue
            if not cards.production_choices(card_id):
                produced.update(cards.produces(card_id))
        if not sellable_only:
            for stage in self.wonder_stages(peer_id):
                if name and not cards.wonder_stage_production_choices(name, side, stage):
                    produced.update(cards.wonder_stage_production(name, side, stage))
        return produced

    def production_choices(self, peer_id: int, cards: CardDatabase, sellable_only: bool = False) -> List[List[str]]:
        choices: List[List[str]] = []
        for card_id in self.tableau(peer_id):
            if sellable_only and not cards.is_sellable(card_id):
                continue
            opts = cards.production_choices(card_id)
            if opts:
                choices.append(opts)
        if not sellable_only:
            board = self.wonders.get(peer_id, {})
            name = str(board.get("board", ""))
            side = str(board.get("side", "A"))
            for stage in self.wonder_stages(peer_id):
                if name:
                    opts = cards.wonder_stage_production_choices(name, side, stage)
                    if opts:
                        choices.append(opts)
        return choices

    def unmet_resources(self, peer_id: int, cards: CardDatabase, cost: Dict[str, int]) -> Dict[str, int]:
        fixed = self.production(peer_id, cards, sellable_only=False)
        rem: Dict[str, int] = {}
        for res in RESOURCES:
            short = int(cost.get(res, 0)) - int(fixed.get(res, 0))
            if short > 0:
                rem[res] = short
        if not rem:
            return {}
        choices = [
            [r for r in opts if rem.get(r, 0) > 0]
            for opts in self.production_choices(peer_id, cards, sellable_only=False)
        ]
        choices = [opts for opts in choices if opts]
        if not choices:
            return rem

        best_rem = dict(rem)
        best_total = sum(rem.values())

        def _search(idx: int, cur: Dict[str, int]) -> None:
            nonlocal best_rem, best_total
            cur_total = sum(cur.values())
            if cur_total < best_total:
                best_total = cur_total
                best_rem = dict(cur)
                if best_total == 0:
                    return
            if idx >= len(choices) or cur_total == 0:
                return
            used = False
            for r in choices[idx]:
                if cur.get(r, 0) > 0:
                    used = True
                    cur[r] -= 1
                    _search(idx + 1, cur)
                    cur[r] += 1
                    if best_total == 0:
                        return
            if not used:
                _search(idx + 1, cur)

        _search(0, dict(rem))
        return {r: q for r, q in best_rem.items() if q > 0}

    def remove_card(self, card_id: str) -> None:
        self.hand.remove(card_id)


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def new_nonce() -> str:
    return secrets.token_hex(32)


def new_incident_id() -> str:
    return secrets.token_hex(8)


def encode_json(payload: Any) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode_json(payload: bytes) -> Dict[str, Any]:
    if not payload:
        return {}
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("payload must be a JSON object")
    return value
