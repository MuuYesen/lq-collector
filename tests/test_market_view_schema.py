import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "schema"))
from validate import FrameError, validate_frame, validate_manifest, validate_request  # noqa: E402

FIXTURES = ROOT / "schema" / "fixtures"


def load(kind):
    return [(p.name, json.loads(p.read_text("utf-8"))) for p in sorted((FIXTURES / kind).glob("*.json"))]


class MarketViewSchemaTest(unittest.TestCase):
    def test_valid_fixtures(self):
        for name, frame in load("valid"):
            with self.subTest(name):
                validate_frame(frame)

    def test_invalid_fixtures(self):
        for name, frame in load("invalid"):
            with self.subTest(name):
                with self.assertRaises(FrameError):
                    validate_frame(frame)

    def test_cross_field_rules(self):
        quote = dict(load("valid"))["quote.json"]
        with self.assertRaisesRegex(FrameError, "bid exceeds ask"):
            validate_frame({**quote, "bid": "2", "ask": "1"})
        with self.assertRaisesRegex(FrameError, "ahead of receipt"):
            validate_frame({**quote, "source_utc_ns": "9" * 19})

    def test_requests(self):
        for kind, ok in (("valid", True), ("invalid", False)):
            for p in sorted((FIXTURES / "requests" / kind).glob("*.json")):
                with self.subTest(p.name):
                    r = json.loads(p.read_text("utf-8"))
                    if ok:
                        validate_request(r)
                    else:
                        with self.assertRaises(FrameError):
                            validate_request(r)

    def test_manifests(self):
        for kind, ok in (("valid", True), ("invalid", False)):
            for p in sorted((FIXTURES / "manifest" / kind).glob("*.json")):
                with self.subTest(p.name):
                    m = json.loads(p.read_text("utf-8"))
                    if ok:
                        validate_manifest(m)
                    else:
                        with self.assertRaises(FrameError):
                            validate_manifest(m)

    def test_minischema_agrees_with_jsonschema_on_every_fixture(self):
        try:
            from jsonschema import Draft7Validator
        except ImportError:  # the Collector image has no jsonschema; this check runs where it is installed
            self.skipTest("jsonschema is not installed")
        import minischema
        cases = [("market-view.v2.schema.json", FIXTURES / "valid", FIXTURES / "invalid"),
                 ("history-request.v2.schema.json", FIXTURES / "requests" / "valid", FIXTURES / "requests" / "invalid"),
                 ("collector-manifest.v3.schema.json", FIXTURES / "manifest" / "valid", FIXTURES / "manifest" / "invalid")]
        for name, *folders in cases:
            schema = json.loads((ROOT / "schema" / name).read_text("utf-8"))
            full, mini = Draft7Validator(schema), minischema.Validator(schema)
            for folder in folders:
                for path in sorted(folder.glob("*.json")):
                    value = json.loads(path.read_text("utf-8"))
                    self.assertEqual(mini.is_valid(value), full.is_valid(value), f"{name} {path.name}")


if __name__ == "__main__":
    unittest.main()
