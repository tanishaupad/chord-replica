import unittest

from chord.ring import Ring, hash_identifier, in_interval


class RingTests(unittest.TestCase):
    def test_hash_is_stable_and_bounded(self):
        self.assertEqual(hash_identifier("student:42", 6), hash_identifier("student:42", 6))
        self.assertLess(hash_identifier("student:42", 6), 64)

    def test_intervals_wrap_and_have_explicit_endpoints(self):
        self.assertTrue(in_interval(60, 52, 5, 64, include_end=True))
        self.assertTrue(in_interval(0, 52, 5, 64, include_end=True))
        self.assertTrue(in_interval(5, 52, 5, 64, include_end=True))
        self.assertFalse(in_interval(52, 52, 5, 64, include_end=True))
        self.assertFalse(in_interval(30, 52, 5, 64, include_end=True))
        self.assertFalse(in_interval(5, 52, 5, 64))
        self.assertFalse(in_interval(1, 5, 5, 64, include_end=True))

    def test_fingers_match_clockwise_owners(self):
        self.assertEqual(Ring([5, 17, 38, 52]).fingers(5), (17, 17, 17, 17, 38, 38))

    def test_every_entry_routes_to_oracle_owner(self):
        for nodes in ([5], [5, 38], [5, 17, 38, 52], [0, 1, 2, 60, 63]):
            ring = Ring(nodes)
            for entry in nodes:
                for identifier in range(ring.modulus):
                    with self.subTest(nodes=nodes, entry=entry, identifier=identifier):
                        lookup = ring.lookup(entry, identifier)
                        self.assertEqual(lookup.owner, ring.owner(identifier))
                        self.assertEqual(lookup.path[0], entry)
                        self.assertEqual(lookup.path[-1], lookup.owner)

    def test_duplicate_and_invalid_nodes_are_rejected(self):
        with self.assertRaises(ValueError):
            Ring([5, 5])
        with self.assertRaises(ValueError):
            Ring([64])
        with self.assertRaises(ValueError):
            Ring([])


if __name__ == "__main__":
    unittest.main()

