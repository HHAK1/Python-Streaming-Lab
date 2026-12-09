import json
import unittest
from .app import route


class TestValidation(unittest.TestCase):
    def test_bad_messages(self):
        for value, reason in [(None, "null_payload"), (b"\xff", "invalid_utf8_base64"), (b"NaN", "malformed_json"),
                              (b"{", "malformed_json"), (b"[]", "not_an_object"), (b"{}", "invalid_country")]:
            with self.subTest(value=value):
                self.assertEqual(route(value, 9)[1]["reason"], reason)

    def test_count_types(self):
        base = {"ORIGIN_COUNTRY_NAME": " France ", "DEST_COUNTRY_NAME": "Armenia", "extra": 7}
        for count in (True, 1.0, "1", None, -1):
            with self.subTest(count=count):
                self.assertEqual(route(json.dumps(dict(base, count=count)).encode(), 0)[0], "invalid")
        status, row = route(json.dumps(dict(base, count=0)).encode(), 3)
        self.assertEqual((status, row["count"], row["ORIGIN_COUNTRY_NAME"], row["source_offset"]), ("valid", 0, "France", 3))
