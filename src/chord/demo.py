"""Start a small static Chord network for local exploration."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from .network import Peer, build_static_configs, get_json


def main() -> None:
    parser = argparse.ArgumentParser(description="Start a local static Chord ring")
    parser.add_argument("--base-port", type=int, default=8100)
    args = parser.parse_args()
    identifiers = (5, 17, 38, 52)
    peers = [Peer(identifier, f"http://127.0.0.1:{args.base_port + index}") for index, identifier in enumerate(identifiers)]
    processes: list[subprocess.Popen[bytes]] = []
    with tempfile.TemporaryDirectory() as directory:
        try:
            for index, config in enumerate(build_static_configs(peers)):
                path = Path(directory) / f"node-{config.self_peer.identifier}.json"
                path.write_text(json.dumps(config.to_dict()))
                processes.append(
                    subprocess.Popen(
                        [sys.executable, "-m", "chord.node", str(path), "--port", str(args.base_port + index)],
                        env=os.environ.copy(),
                    )
                )
            deadline = time.monotonic() + 5
            for peer in peers:
                while True:
                    try:
                        get_json(f"{peer.url}/health", timeout=0.2)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError(f"node {peer.identifier} did not start")
                        time.sleep(0.05)
            print("Static Chord ring is running:", flush=True)
            for peer in peers:
                print(f"  node {peer.identifier}: {peer.url}", flush=True)
            print(f"Try: curl '{peers[0].url}/lookup?identifier=25'", flush=True)
            print("Press Ctrl+C to stop all nodes.", flush=True)
            while True:
                if any(process.poll() is not None for process in processes):
                    raise RuntimeError("a node exited unexpectedly")
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    main()

