# MP-7-Wonder-Draft-Protocol

A peer-to-peer UDP implementation skeleton for the 7 Wonders Draft protocol (7WD v1).

## Features

- UDP framing and per-peer reliable channels.
- Message serialization and validation.
- Runtime verbose mode toggle.
- Draft turn, resource trading, military resolution, and scoring modules.

## Technologies

- Python 3.10+
- `asyncio` / UDP
- Standard library only

## How to Run

Run all commands from the project root so the `net` and `game` packages are importable.

### Prerequisites

- Python 3.10+ (tested on Python 3.14)

### Run a Peer Instance

Open three separate terminals (or run one instance per machine for multi-PC play) and launch each peer with a unique `--peer-id` and `--port`, along with the **same `--room-code`**:

```bash
python main.py --peer-id 1 --host 0.0.0.0 --port 5001 --room-code test-room
```

```bash
python main.py --peer-id 2 --host 0.0.0.0 --port 5002 --room-code test-room
```

```bash
python main.py --peer-id 3 --host 0.0.0.0 --port 5003 --room-code test-room
```

> **Note:** `--room-code` can be any string you choose, as long as all 3 peers use the exact same room code to discover each other and form a session.

#### Optional Flags
* `--quiet` — Starts the peer with verbose packet logging disabled (verbose mode is enabled by default).
* `--name <display_name>` — Sets a custom display name in the lobby.
* `--auto-vote <count>` — Automatically casts the lobby start vote once enough peers join.

Example with optional flags:

```bash
python main.py --peer-id 1 --host 0.0.0.0 --port 5001 --room-code test-room --name Alice --auto-vote 3 --quiet
```

For multi-PC play, run `main.py` on each machine with its own `--peer-id`, `--host`, and `--port`, while keeping `--room-code` identical across all peers.

### Runtime Verbose Mode Toggle

While a peer is running:

1. Click inside the console window so it has input focus.
2. Type `v` and press Enter to toggle verbose mode.
3. Type `verbose on` or `verbose off` to set it explicitly.

### Stopping the Peer

Press `Ctrl+C` to stop the asyncio runner and close the peer socket.

## Project Structure

```text
CSNETWK_MP_7WD/
├── .gitignore
├── README.md
├── main.py
├── display.py
├── data/
│   └── Card Database 7WD - Legend & Notes.csv
│   └── Card Database 7WD - Age I Cards.csv
│   └── Card Database 7WD - Age II Cards.csv
│   └── Card Database 7WD - Age III Cards.csv
│   └── Card Database 7WD - Guild Cards (Age III).csv
│   └── Card Database 7WD - Wonder Boards.csv
├── game/
│   ├── game.py
│   ├── game_state.py
│   ├── draft.py
│   ├── trading.py
│   ├── scoring.py
│   └── errors.py
└── net/
    ├── frame.py
    ├── channel.py
    ├── message.py
    └── node.py
```

## Module Responsibilities

- `net/frame.py`: packet header packing, unpacking, message type constants.
- `net/channel.py`: per-peer ARQ channel, ACKs, retransmission, ordering.
- `net/message.py`: message payload serialization and validation.
- `net/node.py`: UDP sockets, lobby socket, peer registry, handshake, PING/PONG, wire logging.
- `game/game.py`: `GameEngine`, connects the network callbacks to game logic.
- `game/game_state.py`: shared state, public log, card database adapter, helpers.
- `game/draft.py`: commit-reveal draft turns and hand passing.
- `game/trading.py`: resource query/offer/buy and timeout consensus.
- `game/scoring.py`: military resolution, scoring, and `GAME_END` consensus.
- `game/errors.py`: protocol error and disconnect-fault handling helpers.
- `data/`: reference data for cards and Wonders.

Imports use namespace packages such as `from net.node import PeerNode` and `from game.game_state import GameTimings`; no `__init__.py` files are required on Python 3.10+.
