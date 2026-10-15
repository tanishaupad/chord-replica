"""Pure Chord ring logic, independent of networking and storage."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256


def hash_identifier(value: str, bits: int = 160) -> int:
    """Map a stable string identity into the configured Chord space."""
    if not 1 <= bits <= 256:
        raise ValueError("bits must be between 1 and 256")
    return int.from_bytes(sha256(value.encode("utf-8")).digest(), "big") % (1 << bits)


def in_interval(
    value: int, start: int, end: int, modulus: int, *, include_end: bool = False
) -> bool:
    """Test a clockwise interval, open at start and optionally closed at end.

    Identical endpoints represent an empty interval. Single-node ownership is
    handled explicitly by Ring.owner rather than overloading this convention.
    """
    if modulus < 2 or not all(0 <= item < modulus for item in (value, start, end)):
        raise ValueError("identifiers must lie in a ring of size at least two")
    if start == end:
        return False
    distance = (value - start) % modulus
    width = (end - start) % modulus
    return 0 < distance <= width if include_end else 0 < distance < width


@dataclass(frozen=True)
class Lookup:
    owner: int
    path: tuple[int, ...]

    @property
    def hops(self) -> int:
        return len(self.path) - 1


class Ring:
    """Deterministic reference ring used to verify distributed routing later.

    The global membership list belongs only in this test/reference model. A
    real node must route using local successor and finger information.
    """

    def __init__(self, node_ids: list[int] | tuple[int, ...], bits: int = 6):
        if not 1 <= bits <= 256:
            raise ValueError("bits must be between 1 and 256")
        self.bits = bits
        self.modulus = 1 << bits
        if not node_ids:
            raise ValueError("a ring needs at least one node")
        if any(not 0 <= node < self.modulus for node in node_ids):
            raise ValueError("node identifier outside ring")
        if len(set(node_ids)) != len(node_ids):
            raise ValueError("duplicate node identifier")
        self.nodes = tuple(sorted(node_ids))

    def owner(self, identifier: int) -> int:
        if not 0 <= identifier < self.modulus:
            raise ValueError("identifier outside ring")
        return next((node for node in self.nodes if node >= identifier), self.nodes[0])

    def successor(self, node: int) -> int:
        self._require_node(node)
        return self.nodes[(self.nodes.index(node) + 1) % len(self.nodes)]

    def predecessor(self, node: int) -> int:
        self._require_node(node)
        return self.nodes[(self.nodes.index(node) - 1) % len(self.nodes)]

    def fingers(self, node: int) -> tuple[int, ...]:
        self._require_node(node)
        return tuple(self.owner((node + (1 << index)) % self.modulus) for index in range(self.bits))

    def lookup(self, entry: int, identifier: int) -> Lookup:
        """Route with local finger choices on a stable reference ring."""
        self._require_node(entry)
        if not 0 <= identifier < self.modulus:
            raise ValueError("identifier outside ring")
        current = entry
        path = [current]
        for _ in range(len(self.nodes) + 1):
            if identifier == current:
                return Lookup(current, tuple(path))
            successor = self.successor(current)
            if successor == current or in_interval(
                identifier, current, successor, self.modulus, include_end=True
            ):
                if successor != current:
                    path.append(successor)
                return Lookup(successor, tuple(path))
            candidates = self.fingers(current)
            next_node = next(
                (
                    finger
                    for finger in reversed(candidates)
                    if in_interval(finger, current, identifier, self.modulus)
                ),
                successor,
            )
            if next_node in path:
                raise RuntimeError("lookup encountered a routing cycle")
            current = next_node
            path.append(current)
        raise RuntimeError("lookup exceeded ring size")

    def _require_node(self, node: int) -> None:
        if node not in self.nodes:
            raise ValueError(f"unknown node: {node}")

