# Chord replica

An educational implementation of Chord, beginning with a deterministic ring
model that can serve as an oracle for the networked implementation.

## Current milestone

- Stable SHA-256 based identifiers in a configurable `2^m` space.
- Clockwise interval arithmetic, including wraparound.
- Key ownership, neighbors, finger tables, and a routed lookup with hop traces.
- Exhaustive lookup checks for several small ring configurations.
- Independent HTTP node processes with local successor and finger state.
- Iterative network lookup with an owner, route trace, timeout, and cycle guard.

The `Ring` class deliberately has a complete node list so tests can calculate
the correct answer. Networked nodes hold only local successor and finger state.
Topology is static for this milestone; joining and maintenance come next.

Run tests from the repository root:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

The network test starts four separate node processes and checks every identifier
from every entry node against the reference ring.

Run a four-node example:

```bash
PYTHONPATH=src python3 -m chord.demo
curl 'http://127.0.0.1:8100/lookup?identifier=25'
```

The lookup response includes the owner and visited node IDs. `/state` shows a
node's successor and finger table. Stop the cluster with Ctrl+C.

To run nodes individually, prepare one JSON file per node with `build_static_configs`:

```python
from chord.network import Peer, build_static_configs
peers = [Peer(5, "http://127.0.0.1:8005"), Peer(17, "http://127.0.0.1:8017")]
configs = build_static_configs(peers)
```

Save each `config.to_dict()` as JSON, then start each process with
`PYTHONPATH=src python3 -m chord.node config.json --port PORT`. Query any node
at `/lookup?identifier=KEY_ID`; use `/state` to inspect its local routing state.

## Next milestones

1. Add create, join, stabilization, and finger maintenance.
2. Add key/value operations and data transfer on membership changes.
3. Add successor lists, replicated records, and single-node failure recovery.
4. Measure lookup hops, latency, and recovery time.
