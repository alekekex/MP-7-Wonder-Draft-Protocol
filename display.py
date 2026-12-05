import asyncio
import sys
from typing import Any, Dict, List, Optional, Tuple

from game.game_state import ACTIONS, GameState


class ConsoleUI:
    def __init__(self, state: GameState, engine, input_queue: Optional[asyncio.Queue] = None):
        self.state = state
        self.engine = engine
        self.input_queue = input_queue

    async def choose_action(self, age: int, turn: int, hand: List[str],
                            _state: GameState) -> Tuple[str, str]:
        loop = asyncio.get_running_loop()
        my_coins = self.state.coins.get(self.state.my_peer_id, self.state.starting_coins)
        print(f"\n=== Age {age} | Turn {turn} | Seat {self.state.seat} | Coins: {my_coins} ===")
        print("Hand:", ", ".join(f"[{i}] {cid}" for i, cid in enumerate(hand)))
        print("Actions: <index_or_card_id> <BUILD|WONDER_STAGE|DISCARD> | gm <msg> | dm <peer_id> <msg> | v")

        while True:
            if self.input_queue is not None:
                raw = await self.input_queue.get()
            else:
                raw = await loop.run_in_executor(None, sys.stdin.readline)
            if not raw:
                return hand[0], "DISCARD"
            line = raw.strip()
            if not line:
                continue
            lower = line.lower()
            if lower in ("v", "verbose") and self.engine is not None:
                self.engine.node.set_verbose(not self.engine.node.verbose)
                continue
            if lower == "verbose on" and self.engine is not None:
                self.engine.node.set_verbose(True)
                continue
            if lower == "verbose off" and self.engine is not None:
                self.engine.node.set_verbose(False)
                continue
            if lower.startswith("gm ") and self.engine is not None:
                self.engine.send_gm(line[3:].strip())
                continue
            if lower.startswith("dm ") and self.engine is not None:
                dm_parts = line[3:].strip().split(None, 1)
                if len(dm_parts) == 2 and dm_parts[0].isdigit():
                    self.engine.send_dm(int(dm_parts[0]), dm_parts[1])
                else:
                    print("Usage: dm <peer_id> <message>")
                continue

            parts = line.split()
            action = parts[-1].upper() if len(parts) > 1 and parts[-1].upper() in ACTIONS else "DISCARD"
            card_token = " ".join(parts[:-1]) if (len(parts) > 1 and parts[-1].upper() in ACTIONS) else line
            try:
                idx = int(card_token)
                card_id = hand[idx] if 0 <= idx < len(hand) else card_token
            except ValueError:
                card_id = card_token
            if card_id in hand and action in ACTIONS:
                return card_id, action
            print("Invalid input. Enter: <index_or_card_id> <BUILD|WONDER_STAGE|DISCARD>")

    def on_age_finished(self, age: int) -> None:
        print(f"\n--- End of Age {age} ---")
        for pid in self.state.live_peers():
            coins = self.state.coins.get(pid, self.state.starting_coins)
            print(f"  Peer {pid} (seat {self.state.seat_of(pid)}): {coins} coins")

    def on_game_finished(self, result: Dict[str, Any]) -> None:
        print("\n=== GAME OVER ===")
        print(f"Winner seat: {result.get('winner_seat')}")
        for row in result.get("final_scores", []):
            print(f"  Seat {row['seat']}: total={row['total']} (coins={row['coins']})")
