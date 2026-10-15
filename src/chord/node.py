"""Run one Chord peer, either created/joined live or from static demo config."""

import argparse
import json
from pathlib import Path

from .membership import MutableNode
from .network import NodeConfig, Peer, serve


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one Chord node")
    parser.add_argument("config", nargs="?", type=Path, help="optional static demo configuration")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--id", type=int, help="node identifier for a live ring")
    parser.add_argument("--bits", type=int, default=6)
    parser.add_argument("--join", help="URL of any running node to join")
    parser.add_argument("--interval", type=float, default=0.2, help="maintenance interval in seconds")
    parser.add_argument("--db", type=Path, help="SQLite file for durable node data")
    parser.add_argument("--retry-window", type=float, default=86400,
                        help="seconds to remember write request IDs (default: 86400)")
    parser.add_argument("--replication-mode", choices=("delta", "full"), default="delta",
                        help="delta is the normal protocol; full preserves the old path for benchmarks")
    args = parser.parse_args()
    if args.config is not None:
        if args.id is not None or args.join is not None or args.db is not None:
            parser.error("static config cannot be combined with --id, --join, or --db")
        node = NodeConfig.from_dict(json.loads(args.config.read_text()))
    else:
        if args.id is None or args.interval <= 0 or args.retry_window <= 0:
            parser.error("live nodes require --id, a positive --interval, and a positive --retry-window")
        node = MutableNode(Peer(args.id, f"http://{args.host}:{args.port}"), args.bits,
                           joining=args.join is not None,
                           db_path=str(args.db) if args.db else None,
                           retry_window=args.retry_window,
                           replication_mode=args.replication_mode)
    serve(node, args.host, args.port, join=args.join, interval=args.interval)


if __name__ == "__main__":
    main()
