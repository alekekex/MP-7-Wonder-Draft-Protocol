import asyncio
import inspect
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from net.frame import ACTION_ANNOUNCE, CARD_COMMIT, CARD_REVEAL, ERROR, HAND_PASS
from game.game_state import (
    ACTIONS,
    Barrier,
    GameState,
    ProtocolViolation,
    TurnTimeout,
    decode_json,
    new_nonce,
    sha256_hex,
)


class DraftEngine:
    def __init__(self, engine):
        self.engine = engine
        self.state = engine.state
        self.cards = engine.cards
        self.active = False
        self.local: Dict[Tuple[int, int], Dict[str, Any]] = {}
        self.commits: Dict[Tuple[int, int], Dict[int, str]] = {}
        self.reveals: Dict[Tuple[int, int], Dict[int, Dict[str, Any]]] = {}
        self.commit_barriers: Dict[Tuple[int, int], Barrier] = {}
        self.reveal_barriers: Dict[Tuple[int, int], Barrier] = {}
        self.hand_inbound: Dict[Tuple[int, int, int], List[str]] = {}
        self.hand_futures: Dict[Tuple[int, int], asyncio.Future] = {}
        self.commit_misses: Dict[int, int] = {}
        self.discard_pile: List[str] = []

    async def run_age(self, age: int, chooser: Callable) -> None:
        if self.active:
            raise ProtocolViolation("OUT_OF_PHASE", "draft engine is already active")
        self.active = True
        self.state.age = age
        try:
            for turn in range(1, 7):
                await self.run_turn(age, turn, chooser)
        finally:
            self.active = False

    async def run_turn(self, age: int, turn: int, chooser: Callable) -> None:
        key = (age, turn)
        self.state.turn = turn
        hand = list(self.state.hand)
        if not hand:
            raise TurnTimeout(f"no cards in hand for age {age} turn {turn}")
        card_id, action = await self._choose(chooser, age, turn, hand)
        if card_id not in hand:
            raise ValueError(f"chosen card {card_id!r} is not in hand")
        if action not in ACTIONS:
            raise ValueError(f"invalid action {action!r}")
        if action == "BUILD" and not self.engine.trading.affordable(card_id):
            self.engine.note(f"age {age} turn {turn}: {card_id} unaffordable; committing DISCARD")
            action = "DISCARD"
        elif action == "WONDER_STAGE" and not self._wonder_stage_affordable():
            self.engine.note(f"age {age} turn {turn}: wonder stage unaffordable; committing DISCARD")
            action = "DISCARD"
        nonce = new_nonce()
        commitment = sha256_hex(card_id + action + nonce)
        self.local[key] = {
            "card_id": card_id,
            "action": action,
            "nonce": nonce,
            "commitment": commitment,
        }
        self.commits.setdefault(key, {})[self.state.my_peer_id] = commitment
        commit_barrier = Barrier(self.engine.node.loop, self.state.live_peers())
        self.commit_barriers[key] = commit_barrier
        self.engine.send_broadcast(CARD_COMMIT, {
            "age": age,
            "turn": turn,
            "commitment": commitment,
        })
        for already_pid in list(self.commits.get(key, {})):
            commit_barrier.add(already_pid)
        if not await self._wait(commit_barrier, self.engine.timings.t_turn_timeout):
            for peer in sorted(commit_barrier.missing()):
                self._commit_miss(peer, key, commit_barrier)
        self._check_abort()

        reveal = {
            "age": age,
            "turn": turn,
            "action": action,
            "nonce": nonce,
        }
        if action == "BUILD":
            reveal["card_id"] = card_id
        self.reveals.setdefault(key, {})[self.state.my_peer_id] = dict(reveal)
        reveal_barrier = Barrier(self.engine.node.loop, self.state.live_peers())
        self.reveal_barriers[key] = reveal_barrier
        self.engine.send_broadcast(CARD_REVEAL, reveal)
        for already_pid, rev_payload in list(self.reveals.get(key, {}).items()):
            if already_pid == self.state.my_peer_id or self._verify_reveal(already_pid, key, rev_payload):
                reveal_barrier.add(already_pid)
            else:
                reveal_barrier.remove(already_pid)
        if not await self._wait(reveal_barrier, self.engine.timings.t_turn_timeout):
            for peer in sorted(reveal_barrier.missing()):
                self._reveal_miss(peer, key, reveal_barrier)
        self._check_abort()

        self.state.remove_card(card_id)
        if action == "BUILD":
            cost_paid, success = await self.engine.trading.resolve_build(age, turn, card_id)
            if not success:
                self.engine.note(f"age {age} turn {turn}: build failed; announcing DISCARD")
                action = "DISCARD"
                cost_paid = {}
                self._gain_coins(3)
        elif action == "WONDER_STAGE":
            stage_index = len(self.state.wonder_stages(self.state.my_peer_id)) + 1
            cost_paid = await self._pay_wonder_stage()
            if cost_paid is None:
                self.engine.note(f"age {age} turn {turn}: wonder stage payment failed; announcing DISCARD")
                action = "DISCARD"
                self._gain_coins(3)
            else:
                announce_payload = {
                    "action": "WONDER_STAGE",
                    "age": age,
                    "turn": turn,
                    "stage_index": stage_index,
                }
                self.state.append_public(
                    "ACTION_ANNOUNCE",
                    self.state.my_peer_id,
                    age,
                    turn,
                    announce_payload,
                )
                self.engine.send_broadcast(ACTION_ANNOUNCE, announce_payload)
                if self._is_halikarnassus_stage(self.state.my_peer_id, stage_index):
                    tableau_set = set(self.state.tableau(self.state.my_peer_id))
                    for idx, disc_card in enumerate(self.discard_pile):
                        if disc_card not in tableau_set:
                            self.discard_pile.pop(idx)
                            self._announce_build(age, turn, disc_card, {"coins": 0, "resources_bought": []})
                            break

        if action == "DISCARD":
            if not (self.local[key]["action"] == "DISCARD"):
                pass
            else:
                self._gain_coins(3)
            self.discard_pile.append(card_id)
            discard_payload = {"action": "DISCARD", "age": age, "turn": turn}
            self.state.append_public(
                "ACTION_ANNOUNCE",
                self.state.my_peer_id,
                age,
                turn,
                discard_payload,
            )
            self.engine.send_broadcast(ACTION_ANNOUNCE, discard_payload)
        elif action == "BUILD":
            self._announce_build(age, turn, card_id, cost_paid)

        if turn == 6 and self.state.hand:
            extra_card = self.state.hand[0]
            if (
                self._is_babylon_b_stage2(self.state.my_peer_id)
                and extra_card not in self.state.tableau(self.state.my_peer_id)
            ):
                self.state.remove_card(extra_card)
                self._announce_build(age, turn, extra_card, {"coins": 0, "resources_bought": []})
            else:
                self.discard_pile.append(extra_card)
                self.state.hand = []

        self._check_abort()
        if not await self._hand_pass(age, turn):
            raise TurnTimeout(f"HAND_PASS barrier failed at age {age} turn {turn}")
        self._cleanup_turn(key)

    def _check_abort(self) -> None:
        if self.engine.aborted or len(self.state.live_peers()) < 3:
            reason = self.engine.abort_reason or "QUORUM_LOST"
            raise ProtocolViolation("TIMEOUT", f"session aborted ({reason})")

    async def _choose(self, chooser: Callable, age: int, turn: int,
                      hand: Sequence[str]) -> Tuple[str, str]:
        result = chooser(age, turn, list(hand), self.state)
        if inspect.isawaitable(result):
            result = await result
        if not isinstance(result, tuple) or len(result) != 2:
            raise ValueError("chooser must return (card_id, action)")
        return str(result[0]), str(result[1]).upper()

    async def _wait(self, barrier: Barrier, timeout: float) -> bool:
        try:
            await asyncio.wait_for(asyncio.shield(barrier.future), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def _commit_miss(self, peer: int, key: Tuple[int, int], barrier: Barrier) -> None:
        self.commit_misses[peer] = self.commit_misses.get(peer, 0) + 1
        self.engine.broadcast_error(
            "TIMEOUT",
            f"peer {peer} missed CARD_COMMIT at age {key[0]} turn {key[1]}",
            peer,
        )
        if self.commit_misses[peer] >= 2:
            self.engine.trading.consensus.single_miss(peer, "missed two CARD_COMMIT barriers")
        barrier.remove(peer)

    def _reveal_miss(self, peer: int, key: Tuple[int, int], barrier: Barrier) -> None:
        self.engine.broadcast_error(
            "TIMEOUT",
            f"peer {peer} missed CARD_REVEAL at age {key[0]} turn {key[1]}",
            peer,
        )
        self.engine.trading.consensus.single_miss(peer, "missed CARD_REVEAL barrier")
        barrier.remove(peer)

    def _verify_reveal(self, peer: int, key: Tuple[int, int], payload: Dict[str, Any]) -> bool:
        commitment = self.commits.get(key, {}).get(peer)
        if commitment is None:
            self.engine.note(f"no CARD_COMMIT stored for peer {peer} at {key}")
            return False
        action = str(payload.get("action", "")).upper()
        nonce = str(payload.get("nonce", ""))
        if action not in ACTIONS:
            self.engine.broadcast_error("MALFORMED_MESSAGE", "invalid action in CARD_REVEAL", peer)
            return False
        if action == "BUILD":
            card_id = str(payload.get("card_id", ""))
            if not card_id:
                self.engine.broadcast_error("MALFORMED_MESSAGE", "BUILD reveal missing card_id", peer)
                return False
            actual = sha256_hex(card_id + action + nonce)
            if actual != commitment:
                self.engine.broadcast_error(
                    "COMMITMENT_MISMATCH",
                    f"CARD_REVEAL hash mismatch from peer {peer}",
                    peer,
                )
                return False
            if self.cards.cards and card_id not in self.cards.cards:
                self.engine.broadcast_error(
                    "MALFORMED_MESSAGE",
                    f"unknown card_id {card_id!r} in CARD_REVEAL from peer {peer}",
                    peer,
                )
                return False
            if self.cards.cards:
                pre_events = [e for e in self.state.public_events if (e.age, e.turn) < key]
                snap = self.state.clone_with_events(pre_events)
                if not self.engine.trading.affordable(
                    card_id, peer_id=peer, state=snap, age=key[0], turn=key[1]
                ):
                    self.engine.broadcast_error(
                        "OUT_OF_PHASE",
                        f"CARD_REVEAL BUILD {card_id!r} from peer {peer} is unaffordable or duplicate",
                        peer,
                    )
                    return False
        return True

    def _gain_coins(self, amount: int) -> None:
        peer = self.state.my_peer_id
        self.state.coins[peer] = self.state.coins.get(peer, self.state.starting_coins) + amount

    def _wonder_stage_affordable(self) -> bool:
        peer = self.state.my_peer_id
        board = self.state.wonders.get(peer, {})
        name = str(board.get("board", ""))
        side = str(board.get("side", "A"))
        stage_index = len(self.state.wonder_stages(peer)) + 1
        if not name or not self.cards.wonder_stage(name, side, stage_index):
            return False
        cost = dict(self.cards.wonder_stage_cost(name, side, stage_index))
        coin_cost = int(cost.pop("COINS", 0))
        coins = self.state.coins.get(peer, self.state.starting_coins)
        if coins < coin_cost:
            return False
        needed = self.state.unmet_resources(peer, self.cards, cost)
        total_trade_coins = 0
        for resource, qty in needed.items():
            offers = []
            for seller in self.engine.trading._candidates(resource, peer):
                avail = self.engine.trading._seller_supply(seller, resource)
                if avail > 0:
                    price = self.engine.trading._price_for_buyer(peer, seller, resource)
                    offers.append((price, avail))
            offers.sort()
            rem = qty
            for price, avail in offers:
                take = min(rem, avail)
                total_trade_coins += take * price
                rem -= take
                if rem == 0:
                    break
            if rem > 0:
                return False
        return coins >= coin_cost + total_trade_coins

    async def _pay_wonder_stage(self) -> Optional[Dict[str, Any]]:
        peer = self.state.my_peer_id
        board = self.state.wonders.get(peer, {})
        name = str(board.get("board", ""))
        side = str(board.get("side", "A"))
        stage_index = len(self.state.wonder_stages(peer)) + 1
        if not name or not self.cards.wonder_stage(name, side, stage_index):
            return None
        cost = dict(self.cards.wonder_stage_cost(name, side, stage_index))
        coin_cost = int(cost.pop("COINS", 0))
        coins = self.state.coins.get(peer, self.state.starting_coins)
        if coins < coin_cost:
            return None
        cost_paid: Dict[str, Any] = {"coins": coin_cost, "resources_bought": []}
        needed = self.state.unmet_resources(peer, self.cards, cost)
        for resource in sorted(needed):
            purchased = await self.engine.trading.resolve_resource_purchase(resource, needed[resource])
            if purchased is None:
                return None
            cost_paid["coins"] += sum(int(entry["coins"]) for entry in purchased)
            cost_paid["resources_bought"].extend(purchased)
        self.state.coins[peer] = coins - cost_paid["coins"]
        coins_gained = self.cards.wonder_stage_coins(name, side, stage_index)
        if coins_gained:
            self._gain_coins(coins_gained)
        return cost_paid

    def _is_babylon_b_stage2(self, peer_id: int) -> bool:
        board = self.state.wonders.get(peer_id, {})
        return (
            str(board.get("board", "")).lower() == "babylon"
            and str(board.get("side", "A")).upper() == "B"
            and 2 in self.state.wonder_stages(peer_id)
        )

    def _is_halikarnassus_stage(self, peer_id: int, stage_index: int) -> bool:
        board = self.state.wonders.get(peer_id, {})
        if str(board.get("board", "")).lower() != "halikarnassus":
            return False
        side = str(board.get("side", "A")).upper()
        return (side == "A" and stage_index == 2) or (side == "B" and stage_index in (1, 2, 3))

    def _is_normally_zero_cost(self, snap: GameState, peer_id: int, card_id: str) -> bool:
        if card_id not in self.cards.cards:
            return True
        cost = dict(self.cards.cost(card_id))
        coin_cost = int(cost.pop("COINS", 0))
        prior = set(snap.tableau(peer_id))
        prereqs = set(self.cards.chain_from(card_id))
        if prereqs and (prereqs & prior):
            return True
        if coin_cost == 0 and not snap.unmet_resources(peer_id, self.cards, cost):
            return True
        return False

    def _is_special_wonder_free_build(self, events: Sequence[Any], peer_id: int,
                                      age: int, turn: int) -> bool:
        board = self.state.wonders.get(peer_id, {})
        bname = str(board.get("board", "")).lower()
        bside = str(board.get("side", "A")).upper()
        if bname == "babylon" and bside == "B" and turn == 6:
            has_stage2 = any(
                e.source == peer_id
                and e.payload.get("action") == "WONDER_STAGE"
                and int(e.payload.get("stage_index", 0)) == 2
                and (e.age, e.turn) <= (age, 6)
                for e in events
            )
            turn6_announces = sum(
                1 for e in events
                if e.source == peer_id and e.age == age and e.turn == 6
            )
            if has_stage2 and turn6_announces == 1:
                return True
        if bname == "halikarnassus":
            same_turn = [
                e for e in events
                if e.source == peer_id and e.age == age and e.turn == turn
            ]
            built_hali_stage = any(
                e.payload.get("action") == "WONDER_STAGE"
                and self._is_halikarnassus_stage(peer_id, int(e.payload.get("stage_index", 0)))
                for e in same_turn
            )
            prior_builds = sum(1 for e in same_turn if e.payload.get("action") == "BUILD")
            if built_hali_stage and prior_builds == 0:
                return True
        return False

    def has_olympia_free_build(self, peer_id: int, age: int,
                               turn: Optional[int] = None) -> bool:
        board = self.state.wonders.get(peer_id, {})
        if str(board.get("board", "")).lower() != "olympia" or str(board.get("side", "A")).upper() != "A":
            return False
        cutoff = (age, self.state.turn or 1) if turn is None else (age, turn)
        events = self.state.public_events_sorted({"ACTION_ANNOUNCE"})
        stage2_at = None
        for ev in events:
            if (
                ev.source == peer_id
                and ev.payload.get("action") == "WONDER_STAGE"
                and int(ev.payload.get("stage_index", 0)) == 2
            ):
                stage2_at = (ev.age, ev.turn)
                break
        if stage2_at is None or stage2_at >= cutoff:
            return False
        snap_events: List[Any] = []
        for ev in events:
            if ev.source != peer_id or (ev.age, ev.turn) >= cutoff:
                continue
            if ev.age == age and ev.payload.get("action") == "BUILD":
                cost_paid = ev.payload.get("cost_paid") or {}
                zero_cost = int(cost_paid.get("coins", 0)) == 0 and not cost_paid.get("resources_bought")
                if zero_cost:
                    cid = str(ev.payload.get("card_id", ""))
                    snap = self.state.clone_with_events(snap_events)
                    if (
                        not self._is_normally_zero_cost(snap, peer_id, cid)
                        and not self._is_special_wonder_free_build(snap_events, peer_id, ev.age, ev.turn)
                    ):
                        return False
            snap_events.append(ev)
        return True

    def _is_legal_zero_cost_build(self, peer_id: int, card_id: str,
                                  age: Optional[int] = None,
                                  turn: Optional[int] = None) -> bool:
        if card_id not in self.cards.cards:
            return True
        eff_age = self.state.age if age is None else age
        eff_turn = self.state.turn if turn is None else turn
        pre_events = [
            e for e in self.state.public_events_sorted({"ACTION_ANNOUNCE"})
            if e.source == peer_id
        ]
        snap = self.state.clone_with_events(pre_events)
        if self._is_normally_zero_cost(snap, peer_id, card_id):
            return True
        if self._is_special_wonder_free_build(pre_events, peer_id, eff_age, eff_turn):
            return True
        if self.has_olympia_free_build(peer_id, eff_age, turn=eff_turn):
            return True
        return False

    def _announce_build(self, age: int, turn: int, card_id: str,
                        cost_paid: Dict[str, Any]) -> None:
        zero_cost = int(cost_paid.get("coins", 0)) == 0 and not cost_paid.get("resources_bought")
        if zero_cost and not self._is_legal_zero_cost_build(self.state.my_peer_id, card_id, age=age, turn=turn):
            prereqs = set(self.cards.chain_from(card_id))
            self.engine.broadcast_error(
                "OUT_OF_PHASE",
                f"zero-cost BUILD {card_id} without prerequisite {sorted(prereqs)}",
                self.state.my_peer_id,
            )
        self.state.coins[self.state.my_peer_id] = (
            self.state.coins.get(self.state.my_peer_id, self.state.starting_coins)
            - int(cost_paid.get("coins", 0))
        )
        self.state.append_public(
            "ACTION_ANNOUNCE",
            self.state.my_peer_id,
            age,
            turn,
            {
                "action": "BUILD",
                "age": age,
                "turn": turn,
                "card_id": card_id,
                "cost_paid": cost_paid,
            },
        )
        coins_gained = self.cards.coin_effect(card_id, self.state, self.state.my_peer_id)
        if coins_gained:
            self._gain_coins(coins_gained)
        self.engine.send_broadcast(ACTION_ANNOUNCE, {
            "action": "BUILD",
            "age": age,
            "turn": turn,
            "card_id": card_id,
            "cost_paid": cost_paid,
        })

    async def _hand_pass(self, age: int, turn: int) -> bool:
        key = (age, turn)
        direction = "left" if age in (1, 3) else "right"
        opposite = "right" if direction == "left" else "left"
        outbound = self.state.active_neighbor(self.state.my_peer_id, direction)
        inbound = self.state.active_neighbor(self.state.my_peer_id, opposite)
        if (
            outbound is None
            or inbound is None
            or outbound == self.state.my_peer_id
            or outbound not in self.engine.node.channels
        ):
            self.engine.note("no live neighbor available for HAND_PASS")
            return False
        cards = [] if turn == 6 else list(self.state.hand)
        self.engine.send(outbound, HAND_PASS, {
            "age": age,
            "turn": turn,
            "cards": cards,
        })
        if (age, turn, inbound) not in self.hand_inbound:
            future = self.engine.node.loop.create_future()
            self.hand_futures[key] = future
            if (age, turn, inbound) not in self.hand_inbound:
                try:
                    await asyncio.wait_for(asyncio.shield(future), self.engine.timings.t_turn_timeout)
                except asyncio.TimeoutError:
                    self.engine.trading.consensus.report_timeout(
                        inbound,
                        f"no HAND_PASS at age {age} turn {turn}",
                    )
                    return False
        received = self.hand_inbound.get((age, turn, inbound))
        self.state.hand = [] if turn == 6 else list(received or [])
        return True

    def on_card_commit(self, peer_id: int, payload: Dict[str, Any]) -> None:
        msg_age = payload.get("age")
        msg_turn = payload.get("turn")
        if not isinstance(msg_age, int) or not isinstance(msg_turn, int) or not (1 <= msg_age <= 3) or not (1 <= msg_turn <= 6):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "bad CARD_COMMIT age/turn", peer_id)
            return
        if (msg_age, msg_turn) < (self.state.age, self.state.turn):
            self.engine.broadcast_error("OUT_OF_PHASE", "CARD_COMMIT age/turn mismatch", peer_id)
            return
        commitment = str(payload.get("commitment", ""))
        if len(commitment) != 64:
            self.engine.broadcast_error("MALFORMED_MESSAGE", "bad CARD_COMMIT commitment", peer_id)
            return
        self.commit_misses[peer_id] = 0
        key = (msg_age, msg_turn)
        self.commits.setdefault(key, {})[peer_id] = commitment
        barrier = self.commit_barriers.get(key)
        if barrier is not None:
            barrier.add(peer_id)

    def on_card_reveal(self, peer_id: int, payload: Dict[str, Any]) -> None:
        msg_age = payload.get("age")
        msg_turn = payload.get("turn")
        if not isinstance(msg_age, int) or not isinstance(msg_turn, int) or not (1 <= msg_age <= 3) or not (1 <= msg_turn <= 6):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "bad CARD_REVEAL age/turn", peer_id)
            return
        if (msg_age, msg_turn) < (self.state.age, self.state.turn):
            self.engine.broadcast_error("OUT_OF_PHASE", "CARD_REVEAL age/turn mismatch", peer_id)
            return
        key = (msg_age, msg_turn)
        self.reveals.setdefault(key, {})[peer_id] = dict(payload)
        barrier = self.reveal_barriers.get(key)
        if barrier is not None:
            if not self._verify_reveal(peer_id, key, payload):
                barrier.remove(peer_id)
                return
            barrier.add(peer_id)

    def on_action_announce(self, peer_id: int, payload: Dict[str, Any]) -> None:
        action = str(payload.get("action", "")).upper()
        if action not in ACTIONS:
            self.engine.broadcast_error("MALFORMED_MESSAGE", "unknown ACTION_ANNOUNCE action", peer_id)
            return
        msg_age = int(payload.get("age", self.state.age))
        msg_turn = int(payload.get("turn", self.state.turn))
        if action == "BUILD":
            cost_paid = payload.get("cost_paid") or {}
            zero_cost = int(cost_paid.get("coins", 0)) == 0 and not cost_paid.get("resources_bought")
            card_id = str(payload.get("card_id", ""))
            if card_id in self.state.tableau(peer_id):
                self.engine.broadcast_error(
                    "OUT_OF_PHASE",
                    f"duplicate BUILD {card_id} from peer {peer_id}",
                    peer_id,
                )
                return
            if zero_cost and not self._is_legal_zero_cost_build(
                peer_id, card_id, age=msg_age, turn=msg_turn
            ):
                prereqs = set(self.cards.chain_from(card_id))
                self.engine.broadcast_error(
                    "OUT_OF_PHASE",
                    f"zero-cost BUILD {card_id} without prerequisite {sorted(prereqs)}",
                    peer_id,
                )
                return
        self.state.append_public(
            "ACTION_ANNOUNCE",
            peer_id,
            msg_age,
            msg_turn,
            dict(payload),
        )

    def on_hand_pass(self, peer_id: int, payload: Dict[str, Any]) -> None:
        msg_age = payload.get("age")
        msg_turn = payload.get("turn")
        if not isinstance(msg_age, int) or not isinstance(msg_turn, int) or not (1 <= msg_age <= 3) or not (1 <= msg_turn <= 6):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "bad HAND_PASS age/turn", peer_id)
            return
        if (msg_age, msg_turn) < (self.state.age, self.state.turn):
            self.engine.broadcast_error("OUT_OF_PHASE", "HAND_PASS age/turn mismatch", peer_id)
            return
        cards = payload.get("cards")
        if not isinstance(cards, list):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "HAND_PASS cards must be a list", peer_id)
            return
        expected = self.state.active_neighbor(self.state.my_peer_id,
                                              "right" if msg_age in (1, 3) else "left")
        if peer_id != expected:
            self.engine.broadcast_error("OUT_OF_PHASE", "HAND_PASS from unexpected sender", peer_id)
            return
        self.hand_inbound[(msg_age, msg_turn, peer_id)] = [str(card) for card in cards]
        future = self.hand_futures.get((msg_age, msg_turn))
        if future is not None and not future.done():
            future.set_result(True)

    def on_peer_gone(self, peer_id: int) -> None:
        for barrier in self.commit_barriers.values():
            if barrier is not None:
                barrier.remove(peer_id)
        for barrier in self.reveal_barriers.values():
            if barrier is not None:
                barrier.remove(peer_id)
        for future in self.hand_futures.values():
            if not future.done():
                future.set_result(None)

    def _cleanup_turn(self, key: Tuple[int, int]) -> None:
        self.local.pop(key, None)
        self.commits.pop(key, None)
        self.reveals.pop(key, None)
        self.commit_barriers.pop(key, None)
        self.reveal_barriers.pop(key, None)
        self.hand_futures.pop(key, None)
        for inbound_key in [k for k in self.hand_inbound if k[:2] == key]:
            self.hand_inbound.pop(inbound_key, None)
