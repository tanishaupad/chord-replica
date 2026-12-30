# Chord replica

An educational implementation of Chord, beginning with a deterministic ring
model that can serve as an oracle for the networked implementation.

The reasons behind the protocol and storage choices are kept in
[Design decisions](docs/design-decisions.md).

An optional [Clojure routing port](docs/functional-routing.md) provides a pure,
immutable reference implementation and a cross-language parity check. The
live network nodes remain in Python.

## Current milestone

- Stable SHA-256 based identifiers in a configurable `2^m` space.
- Clockwise interval arithmetic, including wraparound.
- Key ownership, neighbors, finger tables, and a routed lookup with hop traces.
- Exhaustive lookup checks for several small ring configurations.
- Independent HTTP node processes with local successor and finger state.
- Iterative network lookup with an owner, route trace, timeout, and cycle guard.
- Live joins through any running node, followed by stabilization, notification,
  predecessor checks, and incremental finger refresh.
- String key/value operations (`PUT`, `GET`, `DELETE`) through any node, with
  affected records handed to a joining node. Optional SQLite files retain data
  and request IDs across a process restart.
- Graceful leave transfers primary records to the successor and reconnects
  the immediate neighbors.
- One successor keeps a backup copy of each owner's records. A successor list
  helps repair routing after a crash, and the surviving successor promotes
  the failed predecessor's backup records.
- Ordinary writes replicate one changed record and its retry result. A new
  backup first receives a full snapshot; periodic snapshots repair drift.
- Versioned deletion markers prevent an older backup from reviving a key.
- Request IDs make repeated `PUT` and `DELETE` calls idempotent within a
  configurable retry window, including after a join handoff or backup promotion.
- Join handoffs use reusable tokens and a 10-second lease. An interrupted
  transfer can resume; an abandoned one unfreezes the source's keys.
- A live two-node restart test checks that a returning backup catches up, then
  survives the owner's crash after concurrent acknowledged writes.
- A live join test restarts the source while a handoff is pending, then checks
  that the joining node finishes the transfer without losing data or retry IDs.
- Adversarial tests restart a joining node in a larger ring, exercise competing
  and nonconflicting simultaneous joins, and interrupt one-way peer links.

The `Ring` class deliberately has a complete node list so tests can calculate
the correct answer. Networked nodes hold local neighbor, successor-list, finger,
and record state. Nodes can join, leave gracefully, and recover after a tested
single-node crash. Without `--db`, values remain in memory.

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

To see a ring grow while it runs, use separate terminals:

```bash
PYTHONPATH=src python3 -m chord.node --id 5 --port 8200
PYTHONPATH=src python3 -m chord.node --id 38 --port 8201 --join http://127.0.0.1:8200
PYTHONPATH=src python3 -m chord.node --id 17 --port 8202 --join http://127.0.0.1:8201
```

To keep each node's records, backup, request IDs, and handoff state across a
process restart, give each node a separate SQLite file, for example:

```bash
PYTHONPATH=src python3 -m chord.node --id 5 --port 8200 --db data/node-5.sqlite3
```

Create the `data` directory first. Restart with the same node ID, port, and
database path. A standalone node can resume directly; a node returning to a
live ring should use `--join` and allow membership to converge. The default
request-ID retry window is 24 hours; change it with `--retry-window SECONDS`
on every node. Reuse of an ID after its window expires is a new write.

After a moment, query any entry node:

```bash
curl 'http://127.0.0.1:8200/lookup?identifier=25'
curl 'http://127.0.0.1:8201/state'
```

Write, read, and delete a string value through any live node:

```bash
curl -X PUT 'http://127.0.0.1:8200/kv?key=student-42' \
  -H 'Content-Type: application/json' -d '{"value":"Tanisha"}'
curl 'http://127.0.0.1:8201/kv?key=student-42'
curl -X DELETE 'http://127.0.0.1:8202/kv?key=student-42'
```

For a write that you may retry, choose a unique `X-Request-ID` and reuse it
with the exact same operation, key, and value:

```bash
curl -X PUT 'http://127.0.0.1:8200/kv?key=student-42' \
  -H 'Content-Type: application/json' -H 'X-Request-ID: example-write-1' \
  -d '{"value":"Tanisha"}'
```

You can send the same request to another entry node if the response was lost.
The original result, including its version, is returned without applying the
write twice within the retry window. Reusing an ID with different content
returns HTTP 400 during that window. When the
header is omitted, the server creates an ID and includes it in a successful
response; for retries after a lost response, supply your own ID from the start.

To observe migration, put several keys before starting the next node, then
query `/state` on each node to see its `record_count`. Once the ring converges,
reads through every node return the same values. During a handoff, writes to
the affected range may return HTTP 503; retry them shortly afterward.

To leave gracefully, send `POST /leave` to a live node. It transfers its records
and then exits. To simulate an abrupt failure, kill a node process; the ring
should repair and the next successor should serve completed writes after a
short convergence period. `/state` includes `successors`, `record_count`, and
`replica_count`, and replication byte/message counters for inspection.

The first replication policy uses two copies: a primary and a copy on its
successor. After membership converges, a completed write has received an
acknowledgement from that backup when at least two nodes are present. During failover, operations can return
HTTP 503 and should be retried. A timed-out write has an uncertain outcome.
Without `--db`, backups and primaries are all in memory. With `--db`, local
state survives a process restart. The single-failure write guarantee applies
after a connected ring has converged. A two-node network partition can make a
node appear to be a singleton; it may then acknowledge a write before another
node has a copy. Both nodes repair their routing and backups after the tested
one-way link heals, but writes acknowledged during that partition are not
covered by the failure guarantee.
Ordinary writes send one record and request result to the successor. A new or
out-of-sync backup receives a full snapshot before its acknowledgement counts;
the owner also reconciles with a full snapshot about every five seconds. The
request-ID history is pruned after its retry window. SQLite stores records and request
results in separate tables and commits the two changed rows together on an
ordinary write. Membership transfers and periodic reconciliation still send
larger snapshots. Existing
SQLite files from the previous single-snapshot format migrate when opened.

A join token can be queried at `/handoff/status?token=...` and finishing the
same token twice is safe. An unfinished transfer expires after 10 seconds;
the old owner keeps its records and resumes requests. A graceful `/leave`
that fails partway keeps writes frozen and can be called again to finish.
Membership changes still assume a connected network and one change at a time.

Run a repeatable routing comparison (successor-only versus fingers):

```bash
PYTHONPATH=src python3 -m chord.bench --sizes 4 8 16 32 --samples 100 > lookup-results.csv
```

Measure recovery after one local crash, or characterize the limit when an
owner and its backup fail together:

```bash
PYTHONPATH=src python3 -m chord.recovery_bench --keys 8 --fail-count 1
PYTHONPATH=src python3 -m chord.recovery_bench --keys 8 --fail-count 2 --base-port 8610
```

Compare the old full-snapshot write path against the default delta path on
the same 100-key workload:

```bash
PYTHONPATH=src python3 -m chord.write_bench --keys 100 --value-bytes 100
```

The comparison reports median and 95th-percentile write latency, plus actual
JSON replication payload bytes sent by the owner. In one local run, full
snapshots sent 2,115,807 bytes and deltas sent 50,501 bytes (about 42 times
less). The measurements use local processes and loopback HTTP; repeat runs
before drawing conclusions, and do not treat these times as wide-area latency.
With two adjacent failures, the four-node experiment can lose keys because
both copies are gone; `recovered_keys` reports what was observed rather than
promising recovery.

The default ring has 64 identifiers (`--bits 6`). Set the same `--bits` on all
live nodes if you choose another size. Node identifiers must be unique.

To run nodes individually, prepare one JSON file per node with `build_static_configs`:

```python
from chord.network import Peer, build_static_configs
peers = [Peer(5, "http://127.0.0.1:8005"), Peer(17, "http://127.0.0.1:8017")]
configs = build_static_configs(peers)
```

Save each `config.to_dict()` as JSON, then start each process with
`PYTHONPATH=src python3 -m chord.node config.json --port PORT`. Query any node
at `/lookup?identifier=KEY_ID`; use `/state` to inspect its local routing state.

## Improvements to evaluate next

1. If writes must remain protected during network partitions, define a stricter
   availability/consistency policy and test it with multi-node partitions.
2. If surviving two adjacent failures becomes a goal, increase the replication
   factor and revise the write-acknowledgment policy.
3. Expand stress testing for repeated topology changes and larger rings.
