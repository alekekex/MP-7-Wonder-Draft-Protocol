from typing import Any, Callable, Dict, Optional

from net.frame import (
    ACTION_ANNOUNCE,
    AGE_END,
    CARD_COMMIT,
    CARD_REVEAL,
    DIRECT_MESSAGE,
    DISCONNECT,
    ERROR,
    GAME_END,
    GROUP_MESSAGE,
    HAND_PASS,
    RESOURCE_BUY,
    RESOURCE_OFFER,
    RESOURCE_QUERY,
    SCORE_REPORT,
)
from game.game_state import GameTimings, ProtocolViolation, decode_json, encode_json
from game.draft import DraftEngine
from game.scoring import ScoringEngine
from game.trading import ResourceTrader


class GameEngine:
    def __init__(self, node, state, card_db, timings: Optional[GameTimings] = None,
                 on_age_finished: Optional[Callable[[int], None]] = None,
                 on_game_finished: Optional[Callable[[Dict[str, Any]], None]] = None):
        self.node = node
        self.state = state
        self.cards = card_db
        self.timings = timings or GameTimings()
        self.on_age_finished_callback = on_age_finished
        self.on_game_finished_callback = on_game_finished
        self.aborted: bool = False
        self.abort_reason: Optional[str] = None
        self.trading = ResourceTrader(self)
        self.draft = DraftEngine(self)
        self.scoring = ScoringEngine(self)
        node.on_message = self.handle_message
        node.on_channel_failed = self.on_channel_failed

    def abort(self, reason: str = "QUORUM_LOST") -> None:
        self.aborted = True
        self.abort_reason = reason
        self.note(f"session aborted: {reason}")

    def send(self, peer_id: int, mtype: int, payload: Any) -> None:
        self.node.send(peer_id, mtype, encode_json(payload))

    def send_broadcast(self, mtype: int, payload: Any) -> None:
        self.node.broadcast(mtype, encode_json(payload))

    def broadcast_error(self, code: str, detail: str,
                        offending_peer: Optional[int] = None,
                        incident_id: Optional[str] = None) -> None:
        target = self.state.my_peer_id if offending_peer is None else offending_peer
        offender_seat = self.state.seats.get(target, max(0, min(6, target - 1)))
        payload: Dict[str, Any] = {
            "code": code,
            "offending_peer": offender_seat,
            "detail": detail,
        }
        if incident_id:
            payload["incident_id"] = incident_id
        self.send_broadcast(ERROR, payload)
        self.note(f"ERROR {code}: {detail}")

    def send_dm(self, peer_id: int, text: str) -> None:
        if peer_id not in self.node.channels:
            self.note(f"cannot DM peer {peer_id}: no active channel")
            return
        self.send(peer_id, DIRECT_MESSAGE, {"text": text})

    def send_gm(self, text: str) -> None:
        self.send_broadcast(GROUP_MESSAGE, {"text": text})

    def note(self, text: str) -> None:
        self.node._note(text)

    def mark_gone(self, peer_id: int) -> None:
        if peer_id == self.state.my_peer_id or not self.state.is_live(peer_id):
            return
        self.state.mark_gone(peer_id)
        self._notify_gone(peer_id)
        try:
            self.node.remove_peer(peer_id)
        except Exception:
            pass

    def on_channel_failed(self, peer_id: int) -> None:
        self.note(f"channel to peer {peer_id} failed permanently after RETRY_MAX; awaiting mesh consensus")
        if self.trading.consensus.fault_manager is None:
            self.trading.consensus.channel_failed(peer_id)

    def handle_message(self, peer_id: int, mtype: int, payload_bytes: bytes) -> None:
        try:
            payload = decode_json(payload_bytes)
        except Exception:
            self.broadcast_error("MALFORMED_MESSAGE", f"invalid JSON from peer {peer_id}", peer_id)
            return
        if mtype == ERROR:
            self._handle_error(peer_id, payload)
            return
        if mtype == DISCONNECT:
            if self.state.is_live(peer_id):
                self.mark_gone(peer_id)
            return
        if mtype == DIRECT_MESSAGE:
            text = str(payload.get("text", ""))
            print(f"\n[DM from Peer {peer_id} (seat {self.state.seat_of(peer_id)})]: {text}", flush=True)
            return
        if mtype == GROUP_MESSAGE:
            text = str(payload.get("text", ""))
            print(f"\n[GM from Peer {peer_id} (seat {self.state.seat_of(peer_id)})]: {text}", flush=True)
            return
        if not self.state.is_live(peer_id):
            return
        try:
            if mtype == CARD_COMMIT:
                self.draft.on_card_commit(peer_id, payload)
            elif mtype == CARD_REVEAL:
                self.draft.on_card_reveal(peer_id, payload)
            elif mtype == ACTION_ANNOUNCE:
                self.draft.on_action_announce(peer_id, payload)
            elif mtype == HAND_PASS:
                self.draft.on_hand_pass(peer_id, payload)
            elif mtype == RESOURCE_QUERY:
                self.trading.on_query(peer_id, payload)
            elif mtype == RESOURCE_OFFER:
                self.trading.on_offer(peer_id, payload)
            elif mtype == RESOURCE_BUY:
                self.trading.on_buy(peer_id, payload)
            elif mtype == AGE_END:
                self.scoring.on_age_end(peer_id, payload)
            elif mtype == SCORE_REPORT:
                self.scoring.on_score_report(peer_id, payload)
            elif mtype == GAME_END:
                self.scoring.on_game_end(peer_id, payload)
            else:
                self.broadcast_error("OUT_OF_PHASE", f"unexpected message type {mtype}", peer_id)
        except ProtocolViolation as exc:
            self.broadcast_error(exc.code, exc.detail, exc.offending_peer or peer_id, exc.incident_id)

    def on_age_finished(self, age: int) -> None:
        if self.on_age_finished_callback is None:
            return
        result = self.on_age_finished_callback(age)
        if hasattr(result, "__await__"):
            self.node.loop.create_task(result)

    def on_game_finished(self, result: Dict[str, Any]) -> None:
        if self.on_game_finished_callback is None:
            return
        outcome = self.on_game_finished_callback(result)
        if hasattr(outcome, "__await__"):
            self.node.loop.create_task(outcome)

    async def play_age(self, age: int, initial_hand, chooser: Callable) -> None:
        if isinstance(initial_hand, dict):
            self.state.hand = list(initial_hand[self.state.my_peer_id])
        else:
            self.state.hand = list(initial_hand)
        await self.draft.run_age(age, chooser)
        await self.scoring.resolve_age_end(age)

    async def play_game(self, hands_by_age: Dict[int, Any], chooser: Callable) -> Dict[str, Any]:
        for age in (1, 2, 3):
            await self.play_age(age, hands_by_age[age], chooser)
        return await self.scoring.run_final_scoring()

    def _handle_error(self, peer_id: int, payload: Dict[str, Any]) -> None:
        code = str(payload.get("code", ""))
        detail = str(payload.get("detail", ""))
        offending = payload.get("offending_peer")
        incident = payload.get("incident_id")
        self.note(f"received ERROR {code} from peer {peer_id}: {detail}")
        self.trading.consensus.on_error(
            peer_id,
            code,
            detail,
            incident if isinstance(incident, str) else None,
            offending if isinstance(offending, int) else None,
        )

    def _notify_gone(self, peer_id: int) -> None:
        self.draft.on_peer_gone(peer_id)
        self.trading.consensus.peer_gone(peer_id)
        self.scoring.on_peer_gone(peer_id)
