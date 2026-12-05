import argparse
import asyncio
import hashlib
import sys
import threading
import uuid
import csv
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from net.channel import Timing
from net.frame import LOBBY_SENTINEL

from display import ConsoleUI
from game.ceremony import CeremonyCoordinator
from game.game import GameEngine
from game.game_state import CardDatabase, GameTimings, ProtocolViolation, TurnTimeout
from game.errors import FaultManager
from net.lobby import LobbyManager
from net.node import DEFAULT_BROADCAST, LOBBY_PORT, PeerNode

_RESOURCE_MAP = {
    "wood": "WOOD", "w": "WOOD",
    "ore": "ORE", "o": "ORE",
    "stone": "STONE", "s": "STONE",
    "clay": "CLAY", "c": "CLAY",
    "glass": "GLASS", "g": "GLASS",
    "papyrus": "PAPYRUS", "p": "PAPYRUS",
    "textile": "TEXTILE", "l": "TEXTILE",
}

def _start_stdin_pump(loop: asyncio.AbstractEventLoop) -> asyncio.Queue:
    """Read stdin on a single daemon thread so lobby toggle and ConsoleUI share lines cleanly."""
    queue: asyncio.Queue = asyncio.Queue()

    def _reader() -> None:
        while True:
            line = sys.stdin.readline()
            try:
                loop.call_soon_threadsafe(queue.put_nowait, line)
            except RuntimeError:
                return
            if not line:
                return

    threading.Thread(target=_reader, daemon=True).start()
    return queue


async def _stdin_toggle(node: PeerNode, stop_event: asyncio.Event, stdin_queue: asyncio.Queue) -> None:
    """Type 'v' + Enter before gameplay starts to toggle verbose mode on/off."""
    while not stop_event.is_set():
        read_task = asyncio.create_task(stdin_queue.get())
        stop_task = asyncio.create_task(stop_event.wait())
        done, pending = await asyncio.wait(
            {read_task, stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        for task in pending:
            try:
                await task
            except asyncio.CancelledError:
                pass
        if stop_event.is_set() or read_task.cancelled():
            return
        line = read_task.result()
        if not line:
            return
        cmd = line.strip().lower()
        if cmd in ("v", "verbose"):
            node.set_verbose(not node.verbose)
        elif cmd == "verbose on":
            node.set_verbose(True)
        elif cmd == "verbose off":
            node.set_verbose(False)


async def run_peer(args: argparse.Namespace) -> None:
    # Validate CLI inputs before opening sockets.
    if args.peer_id is not None and not (1 <= args.peer_id <= 7):
        raise ValueError("--peer-id must be between 1 and 7.")
    if args.room_code:
        session_id = hashlib.sha256(args.room_code.encode("utf-8")).digest()[:16]
    else:
        try:
            session_id = bytes.fromhex(args.session_id)
        except ValueError as exc:
            raise ValueError("--session-id must be a valid hex string.") from exc
        if len(session_id) != 16:
            raise ValueError("--session-id must be 16 bytes (32 hex characters).")

    lobby_dests: Optional[List[Tuple[str, int]]] = None
    if args.lobby_dests:
        lobby_dests = []
        for item in args.lobby_dests.split(","):
            item = item.strip()
            if not item:
                continue
            host_part, port_part = item.rsplit(":", 1)
            lobby_dests.append((host_part.strip(), int(port_part.strip())))

    card_db = load_card_database()
    timings = GameTimings(t_turn_timeout=args.turn_timeout)

    # Start PeerNode in Lobby Phase with reserved 0xFFFF sentinel until manifest is derived.
    node = PeerNode(
        session_id=session_id,
        my_peer_id=LOBBY_SENTINEL,
        host=args.host,
        port=args.port,
        timing=Timing(),
        verbose=args.verbose,
    )
    await node.start()
    advertise_host = node.game_addr[0] if args.host in ("0.0.0.0", "") else args.host
    advertise_port = node.game_addr[1]
    await node.start_lobby(
        lobby_port=args.lobby_port,
        broadcast_addr=args.broadcast_addr,
        dests=lobby_dests,
    )

    stdin_queue = _start_stdin_pump(asyncio.get_running_loop())
    stop_toggle = asyncio.Event()
    toggle_task = asyncio.create_task(_stdin_toggle(node, stop_toggle, stdin_queue))
    fault_mgr: FaultManager | None = None

    try:
        verbose_state = "ON" if node.verbose else "OFF"
        node._note(
            f"running on {node.game_addr}; type 'v' + Enter to toggle verbose mode (currently {verbose_state})"
        )

        # Phase 1: Lobby discovery, roster agreement, peer registration, and HELLO handshake.
        lobby_peer_id = args.lobby_peer_id or uuid.uuid4().hex
        display_name = args.name or (f"Peer-{args.peer_id}" if args.peer_id is not None else f"Peer-{lobby_peer_id[:4]}")
        lobby = LobbyManager(
            node=node,
            lobby_peer_id=lobby_peer_id,
            display_name=display_name,
            advertise_host=advertise_host,
            advertise_port=advertise_port,
            quiet_interval=args.lobby_quiet,
            lobby_timeout=args.lobby_timeout,
        )
        session_peer_id, peer_ids, _ = await lobby.wait_for_session(auto_vote_at=args.auto_vote_at)

        # Stop the lobby stdin toggle before ConsoleUI prompts for turn actions.
        stop_toggle.set()
        try:
            await asyncio.wait_for(toggle_task, timeout=0.5)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass

        # Phase 2: Randomness ceremony, ring/wonder/deck setup, and GameState creation.
        ceremony = CeremonyCoordinator(
            node=node,
            my_peer_id=session_peer_id,
            peer_ids=peer_ids,
            cards=card_db,
        )
        ceremony.install()
        try:
            state, hands_by_age = await ceremony.run()
        finally:
            ceremony.restore()

        # Phase 3: Gameplay orchestration with ConsoleUI.
        ui = ConsoleUI(state=state, engine=None, input_queue=stdin_queue)
        engine = GameEngine(
            node=node,
            state=state,
            card_db=card_db,
            timings=timings,
            on_age_finished=ui.on_age_finished,
            on_game_finished=ui.on_game_finished,
        )
        ui.engine = engine

        # Install FaultManager after GameEngine so FaultManager wraps GameEngine's
        # on_message and on_channel_failed handlers instead of being overwritten.
        fault_mgr = FaultManager(
            node=node,
            t_resource_timeout=timings.t_resource_timeout,
            on_peer_disconnected=lambda pid, _reason: engine.mark_gone(pid),
            on_abort=engine.abort,
        )
        fault_mgr.set_seats(state.seats)
        fault_mgr.install()
        engine.trading.consensus.fault_manager = fault_mgr

        await engine.play_game(hands_by_age, ui.choose_action)
    finally:
        stop_toggle.set()
        if not toggle_task.done():
            toggle_task.cancel()
            try:
                await toggle_task
            except asyncio.CancelledError:
                pass
        if fault_mgr is not None:
            fault_mgr.close()
        node.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a 7WD peer instance.")
    parser.add_argument("--peer-id", type=int, default=None, help="Optional label ID (1-7); manifest peer_id is derived from lobby_peer_id")
    parser.add_argument("--host", default="127.0.0.1", help="Local bind host")
    parser.add_argument("--port", type=int, default=0, help="Local UDP port")
    parser.add_argument("--lobby-port", type=int, default=LOBBY_PORT, help="UDP lobby port")
    parser.add_argument("--broadcast-addr", default=DEFAULT_BROADCAST, help="Lobby broadcast address (default: 255.255.255.255)")
    parser.add_argument("--lobby-dests", default="", help="Optional comma-separated host:port list for local multi-port testing")
    parser.add_argument("--lobby-quiet", type=float, default=3.0, help="T_LOBBY_QUIET in seconds (default: 3.0)")
    parser.add_argument("--lobby-timeout", type=float, default=120.0, help="T_LOBBY_TIMEOUT in seconds (default: 120.0)")
    parser.add_argument("--turn-timeout", type=float, default=8.0, help="T_TURN_TIMEOUT in seconds (default: 8.0)")
    parser.add_argument("--room-code", default="", help="Human-chosen room code hashed via SHA256(room_code)[0:16] for session_id")
    parser.add_argument("--name", default="", help="Display name in lobby")
    parser.add_argument("--lobby-peer-id", default="", help="32-char hex lobby peer ID")
    parser.add_argument(
        "--auto-vote-at",
        type=int,
        default=None,
        help="Automatically propose start once this many peers (3-7) are present",
    )
    parser.add_argument(
        "--session-id",
        default="00112233445566778899aabbccddeeff",
        help="32-char hex session ID (ignored if --room-code is set)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        default=True,
        help="Enable verbose wire/event logging (default: True for demo)",
    )
    parser.add_argument(
        "--quiet",
        action="store_false",
        dest="verbose",
        help="Start with verbose logging disabled",
    )
    return parser

def _clean_cell(value: Any) -> str:
    text = str(value or "").strip()
    return "" if text in {"", "—", "-", "N/A", "NA", "None", "null"} else text


def _split_list(value: Any) -> List[str]:
    cleaned = _clean_cell(value)
    if not cleaned:
        return []
    return [part.strip() for part in re.split(r"[,;/]", cleaned) if part.strip() and _clean_cell(part)]


def _parse_cost(cost_str: Any) -> Dict[str, int]:
    cleaned = _clean_cell(cost_str)
    if not cleaned or cleaned.lower() in {"free", "0", "0 coins", "0 coin"}:
        return {}
    cost: Dict[str, int] = {}
    for part in re.split(r"[,;+]", cleaned):
        token = part.strip().lower()
        if not token:
            continue
        coin_match = re.match(r"^(\d+)\s+coins?$", token)
        if coin_match:
            cost["COINS"] = cost.get("COINS", 0) + int(coin_match.group(1))
            continue
        match = re.match(r"^(\d+)\s+(.+)$", token)
        if match:
            qty = int(match.group(1))
            res_key = _RESOURCE_MAP.get(match.group(2).strip(), match.group(2).strip().upper())
            cost[res_key] = cost.get(res_key, 0) + qty
        else:
            res_key = _RESOURCE_MAP.get(token, token.upper())
            cost[res_key] = cost.get(res_key, 0) + 1
    return cost


def _count_colors(state: Any, peer_id: int, colors: set, cards_ref: Dict[str, Dict[str, Any]]) -> int:
    if state is None or peer_id is None:
        return 0
    return sum(
        1 for cid in state.tableau(peer_id)
        if cards_ref.get(cid, {}).get("color", "").upper() in colors
    )


def _count_neighbors_colors(state: Any, peer_id: int, colors: set, cards_ref: Dict[str, Dict[str, Any]], include_self: bool = False) -> int:
    if state is None or peer_id is None:
        return 0
    targets = [p for p in state.neighbors(peer_id) if p is not None]
    if include_self:
        targets.append(peer_id)
    return sum(_count_colors(state, p, colors, cards_ref) for p in targets)


def _count_defeat_tokens(state: Any, peer_id: int) -> int:
    if state is None or peer_id is None:
        return 0
    total = 0
    for nb in state.neighbors(peer_id):
        if nb is None:
            continue
        for ev in state.public_events:
            if ev.kind == "MILITARY":
                tokens = (ev.payload.get("tokens") or {}).get(str(nb), [])
                total += sum(1 for t in tokens if int(t) < 0)
    return total


def _parse_card_effect(name: str, effect_str: Any, cards_ref: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    text = _clean_cell(effect_str)
    parsed: Dict[str, Any] = {
        "effect_text": text,
        "produces": {},
        "vp": 0,
        "shields": 0,
        "coins": 0,
        "sellable": "cannot be sold to neighbors" not in text.lower(),
    }
    if not text:
        return parsed

    # Dynamic Yellow / Purple card effects by exact Card Name (Appendix A).
    if name == "Bazar":
        parsed["coins"] = lambda s, p: 2 * _count_neighbors_colors(s, p, {"GREY"}, cards_ref, include_self=True)
        return parsed
    if name == "Vineyard":
        parsed["coins"] = lambda s, p: _count_neighbors_colors(s, p, {"BROWN"}, cards_ref, include_self=True)
        return parsed
    if name == "Arena":
        parsed["coins"] = lambda s, p: 3 * len(s.wonder_stages(p)) if s and p is not None else 0
        parsed["vp"] = lambda s, p: len(s.wonder_stages(p)) if s and p is not None else 0
        return parsed
    if name == "Chamber of Commerce":
        parsed["coins"] = lambda s, p: 2 * _count_colors(s, p, {"GREY"}, cards_ref)
        parsed["vp"] = lambda s, p: 2 * _count_colors(s, p, {"GREY"}, cards_ref)
        return parsed
    if name == "Haven":
        parsed["coins"] = lambda s, p: _count_colors(s, p, {"BROWN"}, cards_ref)
        parsed["vp"] = lambda s, p: _count_colors(s, p, {"BROWN"}, cards_ref)
        return parsed
    if name == "Lighthouse":
        parsed["coins"] = lambda s, p: _count_colors(s, p, {"YELLOW"}, cards_ref)
        parsed["vp"] = lambda s, p: _count_colors(s, p, {"YELLOW"}, cards_ref)
        return parsed
    if name == "Builders Guild":
        parsed["vp"] = lambda s, p: (
            sum(len(s.wonder_stages(x)) for x in [p, *s.neighbors(p)] if x is not None)
            if s and p is not None else 0
        )
        return parsed
    if name == "Craftsmens Guild":
        parsed["vp"] = lambda s, p: 2 * _count_neighbors_colors(s, p, {"GREY"}, cards_ref)
        return parsed
    if name == "Magistrates Guild":
        parsed["vp"] = lambda s, p: _count_neighbors_colors(s, p, {"BLUE"}, cards_ref)
        return parsed
    if name == "Philosophers Guild":
        parsed["vp"] = lambda s, p: _count_neighbors_colors(s, p, {"GREEN"}, cards_ref)
        return parsed
    if name == "Shipowners Guild":
        parsed["vp"] = lambda s, p: _count_colors(s, p, {"BROWN", "GREY", "PURPLE"}, cards_ref)
        return parsed
    if name == "Spies Guild":
        parsed["vp"] = lambda s, p: _count_neighbors_colors(s, p, {"RED"}, cards_ref)
        return parsed
    if name == "Strategists Guild":
        parsed["vp"] = lambda s, p: _count_defeat_tokens(s, p)
        return parsed
    if name == "Traders Guild":
        parsed["vp"] = lambda s, p: _count_neighbors_colors(s, p, {"YELLOW"}, cards_ref)
        return parsed
    if name == "Workers Guild":
        parsed["vp"] = lambda s, p: _count_neighbors_colors(s, p, {"BROWN"}, cards_ref)
        return parsed

    # Shields: e.g., "1 Military Shield" or "2 Military Shields"
    shield_match = re.search(r"(\d+)\s+(?:military\s+)?shields?\b", text, flags=re.IGNORECASE)
    if shield_match:
        parsed["shields"] = int(shield_match.group(1))

    # Fixed Victory points: e.g., "3 Victory Points (fixed)"
    vp_match = re.search(r"(\d+)\s+(?:victory\s+points?|vp)\b", text, flags=re.IGNORECASE)
    if vp_match:
        parsed["vp"] = int(vp_match.group(1))

    # Immediate Coins: e.g., "Gain 5 coins immediately"
    if "immediately" in text.lower():
        coin_match = re.search(r"gain\s+(\d+)\s+coins?\b", text, flags=re.IGNORECASE)
        if coin_match:
            parsed["coins"] = int(coin_match.group(1))

    # Science symbols
    if "player's choice" in text.lower():
        parsed["science"] = "WILD"
    else:
        for sym in ("TABLET", "COMPASS", "GEAR"):
            if re.search(rf"\b{sym}\b", text, flags=re.IGNORECASE):
                parsed["science"] = sym
                break

    # Production / choices: e.g., "Produces 1 of: Ore, Clay ..." or "Produces 1 Wood"
    prod_match = re.search(r"produces?\s+(.+?)(?:\(|$)", text, flags=re.IGNORECASE)
    if prod_match:
        prod_body = prod_match.group(1).strip()
        if ":" in prod_body:
            _, choices_part = prod_body.split(":", 1)
            choices = [c.strip().rstrip(";") for c in choices_part.split(",") if c.strip()]
            mapped = [_RESOURCE_MAP.get(c.lower(), c.upper()) for c in choices]
            if mapped:
                parsed["production_choices"] = mapped
        else:
            parsed["produces"] = _parse_cost(prod_body)

    return parsed


def load_card_database(data_dir: str = "data") -> CardDatabase:
    base = Path(__file__).resolve().parent / data_dir
    if not base.exists():
        base = Path(data_dir)

    cards: Dict[str, Dict[str, Any]] = {}
    wonders: Dict[str, Dict[str, Any]] = {}
    deck_counts: Dict[int, Dict[str, Dict[int, int]]] = {1: {}, 2: {}, 3: {}}
    guilds: List[str] = []

    card_files = [
        (1, base / "Card Database 7WD - Age I Cards.csv", False),
        (2, base / "Card Database 7WD - Age II Cards.csv", False),
        (3, base / "Card Database 7WD - Age III Cards.csv", False),
        (3, base / "Card Database 7WD - Guild Cards (Age III).csv", True),
    ]

    for age, csv_path, is_guild in card_files:
        if not csv_path.exists():
            continue
        with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
            lines = handle.readlines()
        for row in csv.DictReader(lines[3:]):
            name = _clean_cell(row.get("Card Name"))
            if not name:
                continue
            # RFC 8.2: card_id MUST be the exact Card Name string from the database.
            card_id = name
            effect_info = _parse_card_effect(name, row.get("Effect"), cards)
            if card_id not in cards:
                cards[card_id] = {
                    "id": card_id,
                    "name": name,
                    "age": age,
                    "color": _clean_cell(row.get("Color")).upper(),
                    "cost": _parse_cost(row.get("Cost to Build")),
                    "chain_from": _split_list(row.get("Free-Build After (Chain From)")),
                    "enables_free_build_of": _split_list(row.get("Enables Free Build Of (Chain To)")),
                    **effect_info,
                }
            if is_guild:
                if card_id not in guilds:
                    guilds.append(card_id)
            else:
                age_counts: Dict[int, int] = {}
                for n_players in range(3, 8):
                    raw_count = _clean_cell(row.get(f"Count @{n_players}p"))
                    age_counts[n_players] = int(raw_count) if raw_count.isdigit() else 0
                deck_counts[age][card_id] = age_counts

    wonders_path = base / "Card Database 7WD - Wonder Boards.csv"
    if wonders_path.exists():
        with wonders_path.open("r", encoding="utf-8-sig", newline="") as handle:
            lines = handle.readlines()
        for row in csv.DictReader(lines[3:]):
            board = _clean_cell(row.get("Board"))
            side = _clean_cell(row.get("Side")).upper() or "A"
            if not board:
                continue
            board_entry = wonders.setdefault(board, {"name": board, "sides": {}})
            side_entry = board_entry["sides"].setdefault(
                side,
                {
                    "starting_resource": _parse_cost(row.get("Starting Resource")),
                    "stages": [],
                },
            )
            stage_num = _clean_cell(row.get("Stage"))
            stage_effect = _clean_cell(row.get("Effect"))
            stage_vp_match = re.search(r"(\d+)\s+(?:victory\s+points?|vp)\b", stage_effect, flags=re.IGNORECASE)
            stage_shield_match = re.search(r"(\d+)\s+(?:military\s+)?shields?\b", stage_effect, flags=re.IGNORECASE)
            stage_coin_match = re.search(r"gain\s+(\d+)\s+coins?\b", stage_effect, flags=re.IGNORECASE)
            stage_choices: List[str] = []
            prod_match = re.search(r"produces?\s+(.+?)(?:\(|$)", stage_effect, flags=re.IGNORECASE)
            if prod_match and ":" in prod_match.group(1):
                _, choices_part = prod_match.group(1).split(":", 1)
                choices = [c.strip().rstrip(";") for c in choices_part.split(",") if c.strip()]
                stage_choices = [_RESOURCE_MAP.get(c.lower(), c.upper()) for c in choices]
            stage_science = "WILD" if "player's choice" in stage_effect.lower() and "science" in stage_effect.lower() else None
            side_entry["stages"].append(
                {
                    "stage": int(stage_num) if stage_num.isdigit() else len(side_entry["stages"]) + 1,
                    "cost": _parse_cost(row.get("Cost to Build")),
                    "effect": stage_effect,
                    "vp": int(stage_vp_match.group(1)) if stage_vp_match else 0,
                    "shields": int(stage_shield_match.group(1)) if stage_shield_match else 0,
                    "coins": int(stage_coin_match.group(1)) if stage_coin_match else 0,
                    "production_choices": stage_choices,
                    "science": stage_science,
                }
            )

    return CardDatabase(cards=cards, wonders=wonders, deck_counts=deck_counts, guilds=guilds)

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(run_peer(build_parser().parse_args()))
    except (KeyboardInterrupt, ValueError, ProtocolViolation, TurnTimeout) as exc:
        if isinstance(exc, ValueError):
            print(f"Configuration error: {exc}", file=sys.stderr)
            sys.exit(2)
        if isinstance(exc, ProtocolViolation):
            print(f"\nProtocol violation ({exc.code}): {exc.detail}", file=sys.stderr)
            sys.exit(1)
        if isinstance(exc, TurnTimeout):
            print(f"\nSession ended due to turn timeout: {exc}", file=sys.stderr)
            sys.exit(1)
        print("\nPeer stopped.")