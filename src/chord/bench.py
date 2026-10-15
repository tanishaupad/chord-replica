"""Measure static-ring lookup hops and latency with and without fingers."""

import argparse
import csv
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import replace
from pathlib import Path
from urllib.parse import urlsplit

from .network import Peer, build_static_configs, get_json
from .ring import Ring


def percentile(values: list[float], percent: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * percent))]


def measure(size: int, mode: str, bits: int, samples: int, base_port: int, seed: int) -> dict:
    randomizer = random.Random(seed)
    identifiers = randomizer.sample(range(1 << bits), size)
    ring = Ring(identifiers, bits)
    peers = [Peer(identifier, f"http://127.0.0.1:{base_port + index}")
             for index, identifier in enumerate(identifiers)]
    configs = build_static_configs(peers, bits)
    if mode == "successor_only":
        configs = [replace(config, fingers=(config.successor,) * bits) for config in configs]
    processes = []
    with tempfile.TemporaryDirectory() as directory:
        try:
            for index, config in enumerate(configs):
                path = Path(directory) / f"node-{index}.json"
                path.write_text(json.dumps(config.to_dict()))
                port = urlsplit(config.self_peer.url).port
                processes.append(subprocess.Popen(
                    [sys.executable, "-m", "chord.node", str(path), "--port", str(port)],
                    env=os.environ.copy(), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                ))
            deadline = time.monotonic() + 10
            for peer in peers:
                while True:
                    try:
                        get_json(f"{peer.url}/health", timeout=0.2)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError(f"node {peer.identifier} failed to start")
                        time.sleep(0.03)
            latencies = []
            hops = []
            for _ in range(samples):
                peer = randomizer.choice(peers)
                identifier = randomizer.randrange(1 << bits)
                started = time.perf_counter()
                try:
                    result = get_json(f"{peer.url}/lookup?identifier={identifier}", timeout=2)
                except OSError as exc:
                    raise RuntimeError(
                        f"lookup failed for entry {peer.identifier}, identifier {identifier}, mode {mode}"
                    ) from exc
                latencies.append((time.perf_counter() - started) * 1000)
                if result["owner"]["identifier"] != ring.owner(identifier):
                    raise RuntimeError("benchmark lookup returned the wrong owner")
                hops.append(result["hops"])
            return {
                "nodes": size,
                "mode": mode,
                "samples": samples,
                "mean_hops": round(statistics.mean(hops), 3),
                "p95_hops": percentile(hops, 0.95),
                "mean_latency_ms": round(statistics.mean(latencies), 3),
                "p95_latency_ms": round(percentile(latencies, 0.95), 3),
            }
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


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Chord lookup routing")
    parser.add_argument("--sizes", type=int, nargs="+", default=[4, 8, 16, 32])
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--bits", type=int, default=8)
    parser.add_argument("--base-port", type=int, default=8500)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.samples < 1 or any(size < 1 or size > (1 << args.bits) for size in args.sizes):
        parser.error("samples must be positive and each size must fit the identifier space")
    writer = csv.DictWriter(sys.stdout, fieldnames=["nodes", "mode", "samples", "mean_hops",
                                                   "p95_hops", "mean_latency_ms", "p95_latency_ms"])
    writer.writeheader()
    for size in args.sizes:
        for mode in ("successor_only", "fingers"):
            writer.writerow(measure(size, mode, args.bits, args.samples, args.base_port, args.seed))


if __name__ == "__main__":
    main()
