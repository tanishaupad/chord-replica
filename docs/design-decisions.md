# Chord replica: design decisions

This is the living record of the project's main architectural choices. Update
it when a choice changes, along with the tests that establish its behavior.
The goal is a small, inspectable Chord implementation, not a production DHT.

An optional Clojure port of the deterministic ring logic is described in
[Functional routing port](functional-routing.md). It is kept separate from the
Python network service so the functional experiment can be verified without
changing the live protocol.

## Ring and routing

| Decision | Why | Cost or limit |
| --- | --- | --- |
| Use SHA-256 and truncate to a configurable `m`-bit identifier. The default is `m = 6`. | Identifiers are stable across processes and the small default ring is easy to inspect. | Small rings have frequent collisions; applications must choose unique node IDs. |
| Give each live node only a successor, predecessor, successor list, and finger table. Keep the complete ring only in the reference model used by tests. | This tests Chord's actual distributed routing rather than hiding a central membership list in each node. | Routing can be temporarily stale while membership converges. |
| Use iterative HTTP lookup with a hop trace, timeout, and cycle guard. | Each network step is visible and failures terminate rather than looping forever. | More client-to-node round trips than recursive forwarding. |
| Refresh fingers and stabilize neighbors periodically. Keep a short successor list. | A joining or failed node can be discovered without broadcasting the whole membership list. | Convergence is eventual, and simultaneous failures can defeat the short list. |

## Data and failure behavior

| Decision | Why | Cost or limit |
| --- | --- | --- |
| Accept string values through `PUT`, `GET`, and `DELETE`; hash the key to choose its owner. | Keeps the protocol small while exercising ownership and migration. | No complex values, authentication, or access control. |
| Version records and represent deletion with a tombstone. | An older backup cannot revive a deleted value during promotion. | Tombstones are retained; garbage collection needs a separate safety policy. |
| Keep one backup on the owner's successor. Wait for its acknowledgment before returning a successful write when at least two nodes exist. | A completed write can survive one owner crash after convergence. | One extra network round trip per write; simultaneous failures and partitions are outside the tested guarantee. A singleton has no backup. |
| Use client-supplied `X-Request-ID` for safe retries. Keep the result for 24 hours by default and transfer it with its key. | A lost response can be retried without adding another version, even after a handoff or promotion. | The guarantee ends when the retry window expires; callers must use a unique ID and the same request body. |
| Allow one join handoff per source at a time, freeze its key range, and use a reusable token with a 10-second lease. | The source cannot accept writes that a joining node would miss; interrupted transfers can resume or expire. | Writes in that range can temporarily return 503; a competing join to the same source must retry. |
| Freeze writes during graceful leave and retry its transfer if an HTTP step fails. | Avoids acknowledging new writes while neighbors are being rewired. | A failed leave can remain frozen until retried. |

## Replication protocol

The first implementation sent the owner's full records and request ledger after
every write. That was simple and self-repairing, but the bytes sent per write
grew with all records owned by the node. The current protocol makes ordinary
writes proportional to one record and its request result:

1. A new successor receives a full snapshot before it is treated as a backup.
2. The owner commits a record and request result locally, then sends a
   single-key update containing the current record, its version, the request
   result, and the owner's generation. It returns success only after the backup
   acknowledges the update. If the response is lost, the client may retry the
   same request ID; the owner resends the current key state and original result.
3. The backup applies an update only after it has a baseline snapshot and its
   generation is current or exactly one step behind. A missing baseline or gap
   produces `needs-sync`; the owner sends a full snapshot before succeeding.
   Older updates cannot overwrite newer records or deletion markers.
4. The owner also sends a full snapshot about every five seconds during normal
   stabilization. This repairs drift and handles membership changes that did
   not pass through the ordinary write path.

The full snapshot remains the reconciliation mechanism. It costs bandwidth at
the reconciliation interval, and a membership transfer can still send many
records at once. The generation check is a guard against missing updates; it
is not a consensus protocol. A timed-out write has an uncertain outcome, so
the client should retry with the same request ID.

The node exposes replication payload bytes and full/delta message counts in
`/state`. `--replication-mode full` retains the previous write path solely for
repeatable comparisons; `delta` remains the default. The benchmark runs the
same keys and values through each mode and reports client-observed write
latency and the owner's JSON replication payload bytes. This measures local
transport cost, not packet overhead or wide-area performance.

## Storage and transport

| Decision | Why | Cost or limit |
| --- | --- | --- |
| Use Python's standard-library HTTP server and JSON. | No service dependencies; each node can run in its own process and be inspected with `curl`. | Plain HTTP is local-development transport, not a secure public API. |
| Keep in-memory mode as the default; allow a separate SQLite file per node with `--db`. | Quick demos stay simple, while restart experiments can preserve records, backups, retry results, and handoff state. | Database paths and node identities must remain paired; topology still needs to reconverge after restart. |
| Commit the primary record and request result in one SQLite transaction. Store backup updates in their own transaction. | A restart cannot expose the record without its retry result, or acknowledge a backup update before it is persisted. | SQLite is local to each node; there is no transaction across nodes. |
| Store records and request results in separate tables, migrating older single-snapshot databases on open. | Ordinary writes update only a few rows. | Full handoffs and reconciliation still rewrite groups of rows. |

## Verification and scope

The reference `Ring` model checks ownership and routing. Integration tests
start separate HTTP node processes and exercise joins, leaves, retries,
single-node crashes, backup promotion, and SQLite restart. A live test kills
and restarts a backup, makes concurrent acknowledged writes, then kills the
owner and checks every key and a retried request ID. Another live test restarts
the source of a pending join handoff: its SQLite-backed token and frozen range
survive, the joining node finishes the same transfer, and the original write
result remains retryable. If no joining node returns, the persisted lease can
expire and reopen the range. This is a deliberate choice to keep source-owned
data safe when a restart interrupts the transfer; it can briefly delay writes
in that range. The recovery benchmark
measures how long a four-node ring takes to serve reads after one node is
killed. It also characterizes an adjacent owner-and-backup failure without
asserting data survival: both copies of that owner's keys can be lost. These
tests support the stated single-failure behavior after convergence; they do
not establish safety under arbitrary partitions, unrestricted concurrent joins,
or two simultaneous failures. More replicas and an explicit acknowledgment policy would be needed
to promise survival of two adjacent failures.

Additional live fault tests now cover these cases:

- A joining node is stopped after persisting transferred records but before
  finishing its handoff in a three-node ring. It restarts with the same SQLite
  file, resumes the source's token, and preserves values and retry results.
- A second join aimed at that same source receives a controlled rejection
  while the first handoff is pending; retrying it afterward succeeds. Two
  simultaneous joins aimed at different sources also converge in the tested
  five-node ring. This supports local handoff serialization, not arbitrary
  concurrent membership changes.
- A one-way fault on the replication endpoint makes a write return 503. Once
  the link heals, retrying the same request ID produces one version and a
  backed-up result. A broader one-way peer partition also heals and the ring
  reconverges. In the two-node case, the isolated owner can mistake the peer
  for a crash, become a singleton, and acknowledge a write with no backup.
  This chooses availability during apparent singleton operation and explicitly
  does **not** promise that such a write survives a subsequent owner failure
  before reconciliation. A stricter policy would have to reject writes while
  isolated, sacrificing write availability after a real peer crash.
