# Chord replica

An educational implementation of Chord, beginning with a deterministic ring
model that can serve as an oracle for the networked implementation.

## Current milestone

- Stable SHA-256 based identifiers in a configurable `2^m` space.
- Clockwise interval arithmetic, including wraparound.
- Key ownership, neighbors, finger tables, and a routed lookup with hop traces.
- Exhaustive lookup checks for several small ring configurations.

The `Ring` class deliberately has a complete node list so tests can calculate
the correct answer. Networked nodes will hold only local neighbors and fingers.

Run tests from the repository root:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

## Next milestones

1. Add independent node processes and HTTP messages for lookup.
2. Add create, join, stabilization, and finger maintenance.
3. Add key/value operations and data transfer on membership changes.
4. Add successor lists, replicated records, and single-node failure recovery.
5. Measure lookup hops, latency, and recovery time.

