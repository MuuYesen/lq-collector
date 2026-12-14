"""Shared Collector and receiver wire hash vectors."""
import sys
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "bridge"), str(ROOT)]
from generic_collector import view_v2 as v2  # noqa: E402

class WireVectorTest(unittest.TestCase):
    def test_canonical_wire_and_hash_match_the_shared_vector(self):
        import json
        vector = json.loads((ROOT / "schema" / "fixtures" / "vectors" / "wire-sha256.json").read_text("utf-8"))
        wire = v2.encode(vector["frame"])
        self.assertEqual(wire.decode(), vector["canonical"])
        self.assertEqual(v2.wire_sha256(wire), vector["wire_sha256"])
        ack = v2.expected_ack(vector["frame"], wire)
        self.assertEqual((ack["schema"], ack["status"], ack["delivery_id"]),
                         ("leafquant.market-view-ack.v2", "applied", vector["frame"]["delivery"]["id"]))


    def test_unicode_wire_matches_the_shared_ascii_vector(self):
        import json
        vector = json.loads((ROOT / "schema" / "fixtures" / "vectors" / "wire-sha256-unicode.json").read_text("utf-8"))
        wire = v2.encode(vector["frame"])
        self.assertEqual(wire.decode("ascii"), vector["canonical"])
        self.assertEqual(v2.wire_sha256(wire), vector["wire_sha256"])
