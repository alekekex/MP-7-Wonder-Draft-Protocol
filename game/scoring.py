import asyncio
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

from net.frame import AGE_END, GAME_END, SCORE_REPORT
from game.game_state import (
    SCIENCE_SYMBOLS,
    Barrier,
    ProtocolViolation,
    decode_json,
)


class ScoringEngine:
    def __init__(self, engine):
        self.engine = engine
        self.state = engine.state
        self.cards = engine.cards
        self.age_shields: Dict[int, Dict[int, int]] = {}
        self.age_barriers: Dict[int, Barrier] = {}
        self.tokens: Dict[int, Dict[int, List[int]]] = {}
        self.reports: Dict[int, Dict[str, int]] = {}
        self.score_barrier: Optional[Barrier] = None
        self.game_end_sent = False
        self._game_finished_notified = False
        self.final_result: Optional[Dict[str, Any]] = None

    async def resolve_age_end(self, age: int) -> None:
        shields = self.state.shields(self.state.my_peer_id, self.cards)
        payload = {"age": age, "shields": shields}
        barrier = Barrier(self.engine.node.loop, self.state.live_peers())
        self.age_barriers[age] = barrier
        self.engine.send_broadcast(AGE_END, payload)
        self.age_shields.setdefault(age, {})[self.state.my_peer_id] = shields
        for already_pid in list(self.age_shields.get(age, {})):
            barrier.add(already_pid)
        if not await self._wait(barrier, self.engine.timings.t_age_end_timeout):
            for peer in sorted(barrier.missing()):
                self.engine.broadcast_error(
                    "TIMEOUT",
                    f"peer {peer} missed AGE_END for age {age}",
                    peer,
                )
                self.engine.trading.consensus.single_miss(peer, "missed AGE_END barrier")
                barrier.remove(peer)
        received = self.age_shields.get(age, {})
        received[self.state.my_peer_id] = shields
        self.age_shields[age] = received
        for peer in self.state.live_peers():
            expected = self.state.shields(peer, self.cards)
            if received.get(peer) != expected:
                self.engine.broadcast_error(
                    "AGE_MISMATCH",
                    f"AGE_END shield mismatch for peer {peer}: got {received.get(peer)}, expected {expected}",
                    peer,
                )
                self.engine.trading.consensus.single_miss(peer, "AGE_END shield mismatch")
        self._record_military(age, received)
        self.engine.on_age_finished(age)

    def on_age_end(self, peer_id: int, payload: Dict[str, Any]) -> None:
        age = payload.get("age")
        if not isinstance(age, int) or not (1 <= age <= 3) or age < self.state.age:
            self.engine.broadcast_error("OUT_OF_PHASE", "AGE_END age mismatch", peer_id)
            return
        shields = payload.get("shields")
        if not isinstance(shields, int):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "AGE_END shields must be an integer", peer_id)
            return
        self.age_shields.setdefault(age, {})[peer_id] = shields
        barrier = self.age_barriers.get(age)
        if barrier is not None:
            barrier.add(peer_id)

    async def run_final_scoring(self) -> Dict[str, Any]:
        report = self.compute_report(self.state.my_peer_id)
        self.reports[self.state.my_peer_id] = report
        barrier = Barrier(self.engine.node.loop, self.state.live_peers())
        self.score_barrier = barrier
        self.engine.send_broadcast(SCORE_REPORT, report)
        for already_pid in list(self.reports):
            barrier.add(already_pid)
        if not await self._wait(barrier, self.engine.timings.t_score_timeout):
            for peer in sorted(barrier.missing()):
                self.engine.broadcast_error(
                    "TIMEOUT",
                    f"peer {peer} missed SCORE_REPORT",
                    peer,
                )
                self.engine.trading.consensus.single_miss(peer, "missed SCORE_REPORT barrier")
                barrier.remove(peer)
        live = self.state.live_peers()
        for peer in live:
            expected = self.compute_report(peer)
            actual = self.reports.get(peer)
            if actual != expected:
                self.engine.broadcast_error(
                    "SCORE_MISMATCH",
                    f"SCORE_REPORT mismatch for peer {peer}: got {actual}, expected {expected}",
                    peer,
                )
                raise ProtocolViolation("SCORE_MISMATCH", f"score mismatch for peer {peer}", peer)
        final_scores = [
            {
                "seat": self.state.seat_of(peer),
                "total": int(self.reports[peer]["total"]),
                "coins": self.compute_coins(peer),
            }
            for peer in live
        ]
        final_scores.sort(key=lambda entry: (
            -entry["total"],
            -entry["coins"],
            entry["seat"],
        ))
        result = {
            "winner_seat": final_scores[0]["seat"] if final_scores else self.state.seat,
            "final_scores": final_scores,
        }
        self.final_result = result
        if not self.game_end_sent:
            self.game_end_sent = True
            self.engine.send_broadcast(GAME_END, result)
        if not self._game_finished_notified:
            self._game_finished_notified = True
            self.engine.on_game_finished(result)
        return result

    def on_score_report(self, peer_id: int, payload: Dict[str, Any]) -> None:
        report: Dict[str, int] = {}
        for field in ("military", "treasury", "wonder", "civilian",
                      "scientific", "commercial", "guilds", "total"):
            value = payload.get(field)
            if not isinstance(value, int):
                self.engine.broadcast_error("MALFORMED_MESSAGE", f"bad SCORE_REPORT field {field}", peer_id)
                return
            report[field] = value
        if report["total"] != sum(report[f] for f in (
                "military", "treasury", "wonder", "civilian",
                "scientific", "commercial", "guilds")):
            self.engine.broadcast_error(
                "SCORE_MISMATCH",
                f"SCORE_REPORT total sum mismatch from peer {peer_id}",
                peer_id,
            )
            return
        self.reports[peer_id] = report
        if self.score_barrier is not None:
            self.score_barrier.add(peer_id)

    def on_game_end(self, peer_id: int, payload: Dict[str, Any]) -> None:
        winner = payload.get("winner_seat")
        scores = payload.get("final_scores")
        if not isinstance(winner, int) or not isinstance(scores, list):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "bad GAME_END payload", peer_id)
            return
        if self.final_result is None and not self.game_end_sent:
            self.final_result = dict(payload)
        if self.final_result is not None and not self._game_finished_notified:
            self._game_finished_notified = True
            self.engine.on_game_finished(self.final_result)

    def compute_report(self, peer_id: int) -> Dict[str, int]:
        coins = self.compute_coins(peer_id)
        military = 0
        for by_peer in self.tokens.values():
            military += sum(by_peer.get(peer_id, []))
        tableau = self.state.tableau(peer_id)
        wonder = 0
        board = self.state.wonders.get(peer_id, {})
        name = str(board.get("board", ""))
        side = str(board.get("side", "A"))
        for stage in self.state.wonder_stages(peer_id):
            if name:
                wonder += self.cards.wonder_stage_vp(name, side, stage)
        civilian = 0
        commercial = 0
        guilds = 0
        for card_id in tableau:
            color = self.cards.color(card_id)
            if color == "BLUE":
                civilian += self.cards.civilian_points(card_id)
            elif color == "YELLOW":
                commercial += self.cards.victory_points(card_id, self.state, peer_id)
            elif color == "PURPLE":
                guilds += self.cards.victory_points(card_id, self.state, peer_id)
        if name.lower() == "olympia" and side.upper() == "B" and 3 in self.state.wonder_stages(peer_id):
            best_copied_guild = 0
            for nb in self.state.neighbors(peer_id):
                if nb is None:
                    continue
                for card_id in self.state.tableau(nb):
                    if self.cards.color(card_id) == "PURPLE":
                        best_copied_guild = max(
                            best_copied_guild,
                            self.cards.victory_points(card_id, self.state, peer_id),
                        )
            guilds += best_copied_guild
        report = {
            "military": military,
            "treasury": coins // 3,
            "wonder": wonder,
            "civilian": civilian,
            "scientific": self._science_score(tableau, peer_id),
            "commercial": commercial,
            "guilds": guilds,
        }
        report["total"] = sum(report.values())
        return report

    def compute_coins(self, peer_id: int) -> int:
        balances = {p: self.state.starting_coins for p in self.state.peer_ids}
        for event in self.state.public_events_sorted():
            payload = event.payload
            if event.kind == "ACTION_ANNOUNCE":
                action = payload.get("action")
                if action == "BUILD":
                    cost_paid = payload.get("cost_paid") or {}
                    balances[event.source] = balances.get(event.source, 0) - int(cost_paid.get("coins", 0))
                    for bought in cost_paid.get("resources_bought") or []:
                        seller_seat = bought.get("from_seat")
                        res = str(bought.get("resource", "")).upper()
                        qty = int(bought.get("qty", 0))
                        if isinstance(seller_seat, int) and qty > 0:
                            seller = self.state.peer_at_seat(seller_seat)
                            price = self.engine.trading._price_for_buyer(event.source, seller, res)
                            balances[seller] = balances.get(seller, 0) + qty * price
                    card_id = str(payload.get("card_id", ""))
                    if card_id in self.cards.cards:
                        balances[event.source] += self.cards.coin_effect(
                            card_id, self.state, event.source)
                elif action == "DISCARD":
                    balances[event.source] = balances.get(event.source, 0) + 3
                elif action == "WONDER_STAGE":
                    board = self.state.wonders.get(event.source, {})
                    name = str(board.get("board", ""))
                    side = str(board.get("side", "A"))
                    stage = int(payload.get("stage_index", 0))
                    if name and stage:
                        balances[event.source] += self.cards.wonder_stage_coins(name, side, stage)
        return max(0, int(balances.get(peer_id, self.state.starting_coins)))

    def _science_score(self, tableau: List[str], peer_id: Optional[int] = None) -> int:
        counts: Counter = Counter()
        wild = 0
        for card_id in tableau:
            symbol = self.cards.science_symbol(card_id)
            if symbol == "WILD":
                wild += 1
            elif symbol in SCIENCE_SYMBOLS:
                counts[symbol] += 1
        if peer_id is not None:
            board = self.state.wonders.get(peer_id, {})
            name = str(board.get("board", ""))
            side = str(board.get("side", "A"))
            if name:
                for stage in self.state.wonder_stages(peer_id):
                    sym = self.cards.wonder_stage_science(name, side, stage)
                    if sym == "WILD":
                        wild += 1
                    elif sym in SCIENCE_SYMBOLS:
                        counts[sym] += 1
        best = 0
        for a in range(wild + 1):
            for b in range(wild - a + 1):
                c = wild - a - b
                t = counts["TABLET"] + a
                comp = counts["COMPASS"] + b
                gear = counts["GEAR"] + c
                score = t * t + comp * comp + gear * gear + 7 * min(t, comp, gear)
                best = max(best, score)
        return best

    def _record_military(self, age: int, shields: Dict[int, int]) -> None:
        by_peer: Dict[int, List[int]] = {}
        reward = {1: 1, 2: 3, 3: 5}.get(age, 1)
        for peer in self.state.live_peers():
            left, right = self.state.neighbors(peer)
            tokens = [0, 0]
            if left is not None and peer in shields and left in shields:
                tokens[0] = self._token(shields[peer], shields[left], reward)
            if right is not None and peer in shields and right in shields:
                tokens[1] = self._token(shields[peer], shields[right], reward)
            by_peer[peer] = tokens
        self.tokens[age] = by_peer
        self.state.append_public(
            "MILITARY",
            self.state.my_peer_id,
            age,
            7,
            {"age": age, "tokens": {str(p): v for p, v in by_peer.items()}},
        )

    @staticmethod
    def _token(mine: int, theirs: int, reward: int) -> int:
        if mine > theirs:
            return reward
        if mine < theirs:
            return -1
        return 0

    async def _wait(self, barrier: Barrier, timeout: float) -> bool:
        try:
            await asyncio.wait_for(asyncio.shield(barrier.future), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def on_peer_gone(self, peer_id: int) -> None:
        for barrier in self.age_barriers.values():
            barrier.remove(peer_id)
        if self.score_barrier is not None:
            self.score_barrier.remove(peer_id)
        self.reports.pop(peer_id, None)
