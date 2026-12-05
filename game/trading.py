import asyncio
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from net.frame import DISCONNECT, ERROR, PING, RESOURCE_BUY, RESOURCE_OFFER, RESOURCE_QUERY
from game.game_state import (
    COIN_KEY,
    MANUFACTURED_GOODS,
    RAW_RESOURCES,
    RESOURCES,
    ProtocolViolation,
    decode_json,
    new_incident_id,
)


class FailureConsensus:
    def __init__(self, engine):
        self.engine = engine
        self.state = engine.state
        self.incidents: Dict[str, Dict[str, Any]] = {}
        self.echoed: set = set()
        self.disconnect_sent: set = set()
        self.fault_manager: Any = None

    def report_timeout(self, offending_peer: int, detail: str,
                       incident_id: Optional[str] = None) -> Optional[str]:
        if not self.state.is_live(offending_peer) or offending_peer == self.state.my_peer_id:
            return incident_id
        if self.fault_manager is not None:
            return self.fault_manager.report_resource_timeout(offending_peer, detail)
        incident = incident_id or new_incident_id()
        record = self.incidents.get(incident)
        if record is None:
            expected = set(self.state.live_peers()) - {self.state.my_peer_id, offending_peer}
            record = {
                "offending": offending_peer,
                "expected": expected,
                "reporters": {self.state.my_peer_id},
                "task": None,
                "detail": detail,
            }
            self.incidents[incident] = record
            self.engine.broadcast_error("TIMEOUT", detail, offending_peer, incident)
        else:
            record["reporters"].add(self.state.my_peer_id)
        self._check(incident)
        return incident

    def on_error(self, peer_id: int, code: str, detail: str,
                 incident_id: Optional[str], offending_peer: Optional[int]) -> None:
        if code != "TIMEOUT" or not incident_id:
            return
        if offending_peer is None or not self.state.is_live(offending_peer):
            return
        record = self.incidents.get(incident_id)
        if record is None:
            expected = set(self.state.live_peers()) - {self.state.my_peer_id, offending_peer}
            record = {
                "offending": offending_peer,
                "expected": expected,
                "reporters": {peer_id},
                "task": None,
                "detail": detail,
            }
            self.incidents[incident_id] = record
        else:
            record["offending"] = offending_peer
            record["reporters"].add(peer_id)
        record["expected"].discard(peer_id)
        self._check(incident_id)
        if incident_id not in self.echoed and peer_id != self.state.my_peer_id:
            self.echoed.add(incident_id)
            task = self.engine.node.loop.create_task(self._corroborate(incident_id))
            record["task"] = task

    def channel_failed(self, peer_id: int) -> None:
        self.report_timeout(peer_id, f"channel RETRY_MAX exhausted for peer {peer_id}")

    def single_miss(self, peer_id: int, detail: str) -> None:
        if self.state.is_live(peer_id):
            if self.fault_manager is not None:
                self.fault_manager._mark_disconnected(peer_id, "PROTOCOL_VIOLATION")
            else:
                self._disconnect(peer_id, "PROTOCOL_VIOLATION", detail)

    def peer_gone(self, peer_id: int) -> None:
        for incident, record in list(self.incidents.items()):
            record["expected"].discard(peer_id)
            record["reporters"].discard(peer_id)
            if record.get("offending") == peer_id:
                task = record.get("task")
                if task is not None and not task.done():
                    task.cancel()
                self.incidents.pop(incident, None)
                continue
            self._check(incident)

    async def _corroborate(self, incident: str) -> None:
        record = self.incidents.get(incident)
        if record is None:
            return
        offending = record["offending"]
        for _ in range(2):
            if not self.state.is_live(offending):
                return
            rtt = await self.engine.node.ping(offending, self.engine.timings.t_resource_timeout)
            if rtt is not None:
                return
        if not self.state.is_live(offending):
            return
        self.echoed.add(incident)
        self.engine.broadcast_error("TIMEOUT", record["detail"], offending, incident)
        record["reporters"].add(self.state.my_peer_id)
        self._check(incident)

    def _check(self, incident: str) -> None:
        record = self.incidents.get(incident)
        if record is None:
            return
        if not self.state.is_live(record["offending"]):
            self.incidents.pop(incident, None)
            return
        if record["expected"] and record["expected"] <= record["reporters"]:
            self._disconnect(record["offending"], "TIMEOUT", record["detail"])
            self.incidents.pop(incident, None)
        elif not record["expected"] and self.state.my_peer_id in record["reporters"]:
            self._disconnect(record["offending"], "TIMEOUT", record["detail"])
            self.incidents.pop(incident, None)

    def _disconnect(self, offending: int, reason: str, detail: str) -> None:
        if offending in self.disconnect_sent or not self.state.is_live(offending):
            return
        self.disconnect_sent.add(offending)
        self.engine.note(f"disconnecting peer {offending}: {detail}")
        self.engine.send_broadcast(
            DISCONNECT,
            {"reason": reason, "offending_peer": self.state.seat_of(offending)},
        )
        self.engine.mark_gone(offending)


class ResourceTrader:
    def __init__(self, engine):
        self.engine = engine
        self.state = engine.state
        self.cards = engine.cards
        self.consensus = FailureConsensus(engine)
        self.offers: Dict[Tuple[int, str], Dict[str, Any]] = {}
        self.offer_futures: Dict[Tuple[int, int, str], asyncio.Future] = {}
        self.sold: Dict[Tuple[int, int, int, str], int] = {}

    def _seller_supply(self, seller: int, resource: str, state: Any = None,
                       already_sold: Optional[int] = None) -> int:
        st = self.state if state is None else state
        fixed = int(st.production(seller, self.cards, sellable_only=True).get(resource, 0))
        choice_count = sum(
            1 for opts in st.production_choices(seller, self.cards, sellable_only=True)
            if resource in opts
        )
        sold = self._sold_count(seller, resource) if already_sold is None else already_sold
        return max(0, fixed + choice_count - sold)

    def needs(self, card_id: str, peer_id: Optional[int] = None,
              state: Any = None) -> Tuple[Dict[str, int], int]:
        st = self.state if state is None else state
        peer = st.my_peer_id if peer_id is None else peer_id
        chain_prereqs = set(self.cards.chain_from(card_id))
        if chain_prereqs and (chain_prereqs & set(st.tableau(peer))):
            return {}, 0
        cost = dict(self.cards.cost(card_id))
        coin_cost = int(cost.pop(COIN_KEY, 0))
        needed = st.unmet_resources(peer, self.cards, cost)
        return needed, coin_cost

    def _normal_affordable(self, card_id: str, peer_id: Optional[int] = None,
                           state: Any = None) -> bool:
        st = self.state if state is None else state
        peer = st.my_peer_id if peer_id is None else peer_id
        if card_id in st.tableau(peer):
            return False
        needed, coin_cost = self.needs(card_id, peer, state=st)
        if peer == st.my_peer_id and state is None:
            coins = st.coins.get(peer, st.starting_coins)
        else:
            coins = self.engine.scoring.compute_coins(peer, state=st)
        if coins < coin_cost:
            return False
        total_trade_coins = 0
        for resource, qty in needed.items():
            offers = []
            for seller in self._candidates(resource, peer, state=st):
                avail = self._seller_supply(seller, resource, state=st,
                                            already_sold=0 if state is not None else None)
                if avail > 0:
                    price = self._price_for_buyer(peer, seller, resource, state=st)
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

    def affordable(self, card_id: str, peer_id: Optional[int] = None,
                   state: Any = None, age: Optional[int] = None,
                   turn: Optional[int] = None) -> bool:
        st = self.state if state is None else state
        peer = st.my_peer_id if peer_id is None else peer_id
        if card_id in st.tableau(peer):
            return False
        if self._normal_affordable(card_id, peer_id=peer, state=st):
            return True
        eff_age = st.age if age is None else age
        return self.engine.draft.has_olympia_free_build(peer, eff_age, turn=turn)

    async def resolve_build(self, age: int, turn: int, card_id: str) -> Tuple[Dict[str, Any], bool]:
        if card_id in self.state.tableau(self.state.my_peer_id):
            return {}, False
        if (
            not self._normal_affordable(card_id, self.state.my_peer_id)
            and self.engine.draft.has_olympia_free_build(self.state.my_peer_id, age, turn=turn)
        ):
            return {"coins": 0, "resources_bought": []}, True
        needed, coin_cost = self.needs(card_id)
        coins = self.state.coins.get(self.state.my_peer_id, self.state.starting_coins)
        if coins < coin_cost:
            return {}, False
        cost_paid: Dict[str, Any] = {
            "coins": coin_cost,
            "resources_bought": [],
        }
        for resource in sorted(needed):
            purchased = await self._buy_resource(resource, needed[resource], age, turn)
            if purchased is None:
                return {}, False
            cost_paid["coins"] += sum(int(entry["coins"]) for entry in purchased)
            cost_paid["resources_bought"].extend(purchased)
        return cost_paid, True

    async def resolve_resource_purchase(self, resource: str,
                                        qty: int) -> Optional[List[Dict[str, Any]]]:
        return await self._buy_resource(resource, qty, self.state.age, self.state.turn)

    def on_query(self, peer_id: int, payload: Dict[str, Any]) -> None:
        resource = str(payload.get("resource", "")).upper()
        if resource not in RESOURCES or not isinstance(payload.get("qty"), int):
            self.engine.broadcast_error("MALFORMED_MESSAGE", "invalid RESOURCE_QUERY", peer_id)
            return
        age, turn = self.state.age, self.state.turn
        available = self._seller_supply(self.state.my_peer_id, resource)
        offer = {
            "resource": resource,
            "qty_available": available,
            "price_per_unit": self.price_per_unit(peer_id, resource),
        }
        self.offers[(peer_id, resource)] = dict(offer, age=age, turn=turn)
        self.engine.send(peer_id, RESOURCE_OFFER, offer)

    def on_offer(self, peer_id: int, payload: Dict[str, Any]) -> None:
        resource = str(payload.get("resource", "")).upper()
        if resource not in RESOURCES:
            self.engine.broadcast_error("MALFORMED_MESSAGE", "invalid RESOURCE_OFFER", peer_id)
            return
        self.offers[(peer_id, resource)] = dict(payload, age=self.state.age, turn=self.state.turn)
        key = (peer_id, self.state.age, resource)
        future = self.offer_futures.get(key)
        if future is not None and not future.done():
            future.set_result(dict(payload))

    def on_buy(self, peer_id: int, payload: Dict[str, Any]) -> None:
        resource = str(payload.get("resource", "")).upper()
        qty = int(payload.get("qty", 0))
        coins = int(payload.get("coins", 0))
        offer = self.offers.get((peer_id, resource))
        valid = (
            offer is not None
            and offer.get("age") == self.state.age
            and offer.get("turn") in (self.state.turn, self.state.turn - 1)
            and resource in RESOURCES
            and qty > 0
            and qty <= int(offer.get("qty_available", 0))
            and coins == qty * int(offer.get("price_per_unit", 0))
        )
        if not valid:
            self.engine.broadcast_error("OUT_OF_PHASE", "RESOURCE_BUY does not match an offer", peer_id)
            return
        sold_key = (self.state.age, self.state.turn, self.state.my_peer_id, resource)
        self.sold[sold_key] = self.sold.get(sold_key, 0) + qty
        self.state.coins[self.state.my_peer_id] = (
            self.state.coins.get(self.state.my_peer_id, self.state.starting_coins) + coins
        )
        self.state.append_public(
            "RESOURCE_BUY",
            self.state.my_peer_id,
            self.state.age,
            self.state.turn,
            {
                "buyer_seat": self.state.seat_of(peer_id),
                "seller_seat": self.state.seat_of(self.state.my_peer_id),
                "resource": resource,
                "qty": qty,
                "coins": coins,
            },
        )
        offer["qty_available"] = max(0, int(offer.get("qty_available", 0)) - qty)

    def _price_for_buyer(self, buyer_id: int, seller_id: int, resource: str,
                         state: Any = None) -> int:
        if resource not in RESOURCES:
            return 2
        st = self.state if state is None else state
        left_nb = st.active_neighbor(buyer_id, "left")
        direction = "left" if seller_id == left_nb else "right"
        tableau = st.tableau(buyer_id)
        if resource in RAW_RESOURCES:
            if direction == "left" and "West Trading Post" in tableau:
                return 1
            if direction == "right" and "East Trading Post" in tableau:
                return 1
            wonder = st.wonders.get(buyer_id, {})
            if (
                str(wonder.get("board", "")).lower() == "olympia"
                and str(wonder.get("side", "A")).upper() == "B"
                and 1 in st.wonder_stages(buyer_id)
            ):
                return 1
        if resource in MANUFACTURED_GOODS and "Marketplace" in tableau:
            return 1
        return 2

    def price_per_unit(self, buyer_id: int, resource: str) -> int:
        return self._price_for_buyer(buyer_id, self.state.my_peer_id, resource)

    def _candidates(self, resource: str, peer_id: Optional[int] = None,
                    state: Any = None) -> List[int]:
        st = self.state if state is None else state
        buyer = st.my_peer_id if peer_id is None else peer_id
        candidates: List[int] = []
        for seller in st.neighbors(buyer):
            if seller is None:
                continue
            fixed = int(st.production(seller, self.cards, sellable_only=True).get(resource, 0))
            choice_count = sum(
                1 for opts in st.production_choices(seller, self.cards, sellable_only=True)
                if resource in opts
            )
            if fixed + choice_count > 0:
                candidates.append(seller)
        return sorted(candidates, key=lambda p: st.seat_of(p))

    def _sold_count(self, seller: int, resource: str) -> int:
        key = (self.state.age, self.state.turn, seller, resource)
        return int(self.sold.get(key, 0))

    async def _buy_resource(self, resource: str, qty: int,
                            age: int, turn: int) -> Optional[List[Dict[str, Any]]]:
        candidates = self._candidates(resource)
        if not candidates:
            return None
        for seller in candidates:
            self.engine.send(seller, RESOURCE_QUERY, {"resource": resource, "qty": qty})
        offers = await self._collect_offers(candidates, age, resource)
        if not offers:
            for seller in candidates:
                self.engine.send(seller, RESOURCE_QUERY, {"resource": resource, "qty": qty})
            offers = await self._collect_offers(candidates, age, resource)
        if not offers:
            for seller in candidates:
                self.consensus.report_timeout(seller, f"no RESOURCE_OFFER for {resource}")
            return None
        offers.sort(key=lambda offer: (
            int(offer.get("price_per_unit", 99)),
            self.state.seat_of(offer["_peer"]),
        ))
        plan: List[Tuple[int, int, int]] = []
        remaining = qty
        coins_left = self.state.coins.get(self.state.my_peer_id, self.state.starting_coins)
        for offer in offers:
            if remaining <= 0:
                break
            price = int(offer.get("price_per_unit", 0))
            available = int(offer.get("qty_available", 0))
            if price <= 0 or available <= 0:
                continue
            amount = min(remaining, available, coins_left // price)
            if amount <= 0:
                continue
            spend = amount * price
            plan.append((int(offer["_peer"]), amount, spend))
            remaining -= amount
            coins_left -= spend
        if remaining != 0:
            return None
        purchased: List[Dict[str, Any]] = []
        for seller, amount, spend in plan:
            self.engine.send(seller, RESOURCE_BUY, {
                "resource": resource,
                "qty": amount,
                "coins": spend,
            })
            entry = {
                "from_seat": self.state.seat_of(seller),
                "resource": resource,
                "qty": amount,
                "coins": spend,
            }
            purchased.append(entry)
            self.state.append_public(
                "RESOURCE_BUY",
                self.state.my_peer_id,
                age,
                turn,
                dict(entry, buyer_seat=self.state.seat_of(self.state.my_peer_id)),
            )
            sold_key = (age, turn, seller, resource)
            self.sold[sold_key] = self.sold.get(sold_key, 0) + amount
        return purchased

    async def _collect_offers(self, sellers: Sequence[int], age: int,
                              resource: str) -> List[Dict[str, Any]]:
        futures = []
        for seller in sellers:
            key = (seller, age, resource)
            future = self.offer_futures.get(key)
            if future is None or future.done():
                future = self.engine.node.loop.create_future()
                self.offer_futures[key] = future
            futures.append((seller, future))
        deadline = self.engine.node.loop.time() + self.engine.timings.t_resource_timeout
        while True:
            pending = [future for _, future in futures if not future.done()]
            if not pending:
                break
            remaining = deadline - self.engine.node.loop.time()
            if remaining <= 0:
                break
            done, _ = await asyncio.wait(pending, timeout=remaining,
                                        return_when=asyncio.FIRST_COMPLETED)
            if not done:
                break
        offers: List[Dict[str, Any]] = []
        for seller, future in futures:
            if not future.done():
                continue
            try:
                offer = future.result()
            except Exception:
                continue
            if offer.get("qty_available", 0) > 0:
                offers.append(dict(offer, _peer=seller))
        return offers
