"""Run one Chord peer from a static configuration file."""

import argparse
import json
from pathlib import Path

from .network import NodeConfig, serve


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one Chord node")
    parser.add_argument("config", type=Path, help="JSON configuration for this node")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    config = NodeConfig.from_dict(json.loads(args.config.read_text()))
    serve(config, args.host, args.port)


if __name__ == "__main__":
    main()

