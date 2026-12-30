"""Check every Clojure routing trace against the Python reference model."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys

from chord.network import Peer, build_static_configs, routing_step
from chord.ring import Ring, hash_identifier


CASES = [([5], 6), ([5, 38], 6), ([5, 17, 38, 52], 6),
         ([0, 1, 2, 60, 63], 6), ([3, 59, 128, 200], 8)]


def command() -> list[str]:
    if shutil.which("clojure"):
        return ["clojure", "-M", "-m", "chord.conformance"]
    classpath = os.environ.get("CHORD_CLOJURE_CLASSPATH")
    if classpath:
        return ["java", "-cp", f"{classpath}:src-clj", "clojure.main", "-m", "chord.conformance"]
    raise RuntimeError("install the Clojure CLI or set CHORD_CLOJURE_CLASSPATH to its runtime JARs")


def main() -> None:
    completed = subprocess.run(command(), check=True, text=True, capture_output=True)
    routes = hashes = steps = 0
    configs = {}
    for case_index, (nodes, bits) in enumerate(CASES):
        peers = [Peer(node, f"http://127.0.0.1:{8000 + node}") for node in nodes]
        configs[case_index] = {config.self_peer.identifier: config
                               for config in build_static_configs(peers, bits)}
    for line in completed.stdout.splitlines():
        fields = line.split("\t")
        if fields[0] == "route":
            _, case_index, entry, identifier, owner, path = fields
            nodes, bits = CASES[int(case_index)]
            expected = Ring(nodes, bits).lookup(int(entry), int(identifier))
            assert int(owner) == expected.owner, line
            assert tuple(map(int, path.split(","))) == expected.path, line
            routes += 1
        elif fields[0] == "step":
            _, case_index, entry, identifier, kind, node = fields
            expected = routing_step(configs[int(case_index)][int(entry)], int(identifier))
            assert kind in expected and expected[kind]["identifier"] == int(node), line
            steps += 1
        elif fields[0] == "hash":
            _, bits, value, identifier = fields
            assert int(identifier) == hash_identifier(value, int(bits)), line
            hashes += 1
        else:
            raise AssertionError(f"unexpected Clojure output: {line}")
    expected_routes = sum(len(nodes) * (1 << bits) for nodes, bits in CASES)
    assert routes == expected_routes, f"expected {expected_routes} routes, got {routes}"
    assert steps == expected_routes, f"expected {expected_routes} steps, got {steps}"
    assert hashes == 15, f"expected 15 hashes, got {hashes}"
    print(f"Matched {routes} routing traces, {steps} local steps, and {hashes} hashes against Python")


if __name__ == "__main__":
    try:
        main()
    except (AssertionError, RuntimeError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        raise SystemExit(1) from error
