# Functional routing port: Clojure

This branch ports the **deterministic Chord routing core** from
[`src/chord/ring.py`](../src/chord/ring.py) and the local step in
[`src/chord/network.py`](../src/chord/network.py) to
[`src-clj/chord/ring.clj`](../src-clj/chord/ring.clj). It implements stable
SHA-256 identifiers, clockwise intervals, owner selection, predecessor and
successor selection, finger tables, local next-hop decisions, and lookup paths. The Python HTTP nodes,
storage, and membership protocol still run as before. The Clojure ring is a
reference implementation, not a second network service.

The port accepts immutable input values and returns immutable maps and
vectors. `lookup` is a tail-recursive state transition over `current`, `path`,
and a bounded step count. The complete member list is present only in this
reference model; a live Chord node must still route using local neighbors and
fingers.

## Why use Clojure here?

| Benefit | Practical effect in this project |
| --- | --- |
| Immutable ring data | Tests can reuse a ring value without another lookup changing it. The path records each routing decision explicitly. |
| Pure routing functions | The same input ring, entry, and key identifier yield the same owner and path. This makes exhaustive comparisons and regression tests straightforward. |
| Sequence operations | Finger generation and clockwise candidate selection read as transformations over data rather than updates to shared state. |
| Built-in arbitrary-precision integers | The configured 1–256 bit identifier space can use the same algorithm without special 64-bit overflow handling. |
| Independent implementation | Matching Python and Clojure paths can catch mistakes that a test based on only one implementation might miss. |

| Tradeoff | Consequence |
| --- | --- |
| A second runtime and language | Contributors need Java and the Clojure CLI to run this port; Python remains necessary for the live nodes. |
| JVM startup and allocation | A short one-off routing command has more startup overhead, and persistent collections can allocate more than mutable arrays. No speedup is claimed. |
| Integration work | Moving live routing to Clojure would need an inter-process protocol or a larger rewrite of the HTTP node, storage, and membership code. This branch deliberately avoids that mixed-runtime path. |
| Reference model has global membership | Its lookup is useful for verification, but running it inside every live node would undermine Chord's decentralized design. |
| Validation must stay aligned | Changes to interval semantics or lookup tie-breaking must be reflected in both languages and checked with the parity test. |

## Run the checks

Install the [official Clojure CLI](https://clojure.org/guides/install_clojure),
then run from the repository root:

```bash
clojure -M:test
PYTHONPATH=src python3 scripts/check_clojure_parity.py
```

The Clojure suite exhaustively checks lookup for several small rings. The
parity check compares every owner, **full hop path**, and local routing step
against Python for 1,792 routing cases, plus 15 SHA-256 identifiers at widths from 1 to 256
bits. It exits nonzero if any result differs.

The project pins Clojure 1.12.8 in [`deps.edn`](../deps.edn). The port adds no
third-party Clojure libraries beyond the language runtime.
