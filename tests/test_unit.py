"""Fast local unit tests (no Docker required)."""

from __future__ import annotations

import ast
import csv
import hashlib
import pathlib
import re
import unittest
from datetime import datetime, timezone

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
CSV_PATH = REPO_ROOT / "data" / "customer_care_emails.csv"
CONTRACT_PATH = REPO_ROOT / "schema_contract.yaml"
MANIFEST_PATH = REPO_ROOT / "manifest.yaml"


def _parse_ts_iso_ms_z(raw: str) -> str:
    dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class DatasetAndContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
        self.manifest = yaml.safe_load(MANIFEST_PATH.read_text(encoding="utf-8"))
        with CSV_PATH.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            self.fieldnames = list(reader.fieldnames or [])
            self.rows = list(reader)

    def test_csv_matches_manifest_row_count_and_columns(self) -> None:
        self.assertEqual(len(self.rows), self.manifest["dataset"]["expected_rows"])
        self.assertEqual(len(self.fieldnames), self.manifest["dataset"]["expected_columns"])

    def test_csv_headers_match_schema_contract(self) -> None:
        self.assertEqual(self.fieldnames, self.contract["required_fields"])

    def test_all_email_keys_are_unique(self) -> None:
        keys = set()
        for r in self.rows:
            body = r["message_body"].replace("â€™", "'").strip()
            body_md5 = hashlib.md5(body.encode("utf-8")).hexdigest()
            raw = f"{r['thread_id'].strip()}|{_parse_ts_iso_ms_z(r['timestamp'])}|{r['sender'].strip()}|{body_md5}"
            keys.add(hashlib.sha256(raw.encode("utf-8")).hexdigest())
        self.assertEqual(len(keys), 2259)

    def test_all_timestamps_match_contract_patterns(self) -> None:
        patterns = [re.compile(p) for p in self.contract["timestamp_formats"]["patterns"]]
        for i, r in enumerate(self.rows):
            ts = r["timestamp"].strip()
            self.assertTrue(any(p.match(ts) for p in patterns), f"Row {i} bad timestamp: {ts!r}")

    def test_all_products_map_to_five_canonical_names(self) -> None:
        canonical = {p.lower() for p in self.contract["allowed_values"]["product_types_canonical"]}
        self.assertEqual(len(canonical), 5)
        for i, r in enumerate(self.rows):
            items = ast.literal_eval(r["product_types"])
            self.assertGreater(len(items), 0, f"Row {i} empty product_types")
            for item in items:
                self.assertIn(item.strip().lower(), canonical, f"Row {i} unknown product {item!r}")

    def test_satisfaction_scores_in_contract_range(self) -> None:
        lo = self.contract["ranges"]["customer_satisfaction"]["min"]
        hi = self.contract["ranges"]["customer_satisfaction"]["max"]
        for i, r in enumerate(self.rows):
            val = float(r["customer_satisfaction"])
            self.assertGreaterEqual(val, lo, f"Row {i} below {lo}")
            self.assertLessEqual(val, hi, f"Row {i} above {hi}")


if __name__ == "__main__":
    unittest.main()
