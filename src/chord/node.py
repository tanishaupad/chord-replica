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
    args = parser.parse_args()
    if args.config is not None:
        if args.id is not None or args.join is not None:
            parser.error("static config cannot be combined with --id or --join")
        node = NodeConfig.from_dict(json.loads(args.config.read_text()))
    else:
        if args.id is None or args.interval <= 0:
            parser.error("live nodes require --id and a positive --interval")
        node = MutableNode(Peer(args.id, f"http://{args.host}:{args.port}"), args.bits,
                           joining=args.join is not None)
    serve(node, args.host, args.port, join=args.join, interval=args.interval)


if __name__ == "__main__":
    main()
