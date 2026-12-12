import copy
import importlib.util
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from baostock_runner.storage import Storage


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("import_index_pool", ROOT / "scripts/import_index_pool.py")
IMPORTER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(IMPORTER)


class IndexPoolImportTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.storage = Storage(str(root / "test.sqlite3"), str(root / "audit.jsonl"))
        self.snapshot = json.loads((ROOT / "snapshots/index-pool-2026-11-17.json").read_text())
        self.members = IMPORTER.validate_snapshot(self.snapshot)
        self.basic = [{"code": code, "code_name": row["name"], "ipoDate": "2020-01-01",
                       "outDate": "", "type": "1", "status": "1"}
                      for code, row in self.members.items()]
        self.db = sqlite3.connect(self.storage.db_path)
        self.addCleanup(self.db.close)

    def test_additive_import_preserves_existing_metadata_and_is_idempotent(self):
        overlap = next(iter(self.members))
        self.storage.put_securities([
            {"code": overlap, "name": "existing name", "ipo_date": "2010-01-01", "status": "1"},
            {"code": "sh.600000", "name": "original pool member", "status": "1"},
        ])
        before = self.storage.get_securities()
        report = IMPORTER.import_snapshot(self.db, self.snapshot, self.basic, apply=True)
        self.assertEqual((report["added"], report["overlap"], report["pool_after"]), (149, 1, 151))
        current = {row["code"]: row for row in self.storage.get_securities()}
        for row in before:
            self.assertEqual(current[row["code"]], row)
        self.assertEqual(set(self.storage.get_index_codes("399006", "2026-11-17")),
                         {r["code"] for r in self.snapshot["indices"][0]["constituents"]})
        self.assertEqual(len(self.storage.get_index_codes("000688", "2026-11-17")), 50)
        # An active new member is immediately visible to the existing fetcher.
        self.assertTrue(set(self.members) <= set(self.storage.get_securities_codes()))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM security_versions").fetchone()[0], 151)
        again = IMPORTER.import_snapshot(self.db, self.snapshot, self.basic, apply=True)
        self.assertEqual((again["added"], again["pool_after"]), (0, 151))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM security_versions").fetchone()[0], 151)

    def test_dry_run_writes_nothing(self):
        report = IMPORTER.import_snapshot(self.db, self.snapshot, self.basic)
        self.assertEqual(report["added"], 150)
        for table in ("securities", "security_versions", "index_constituents", "dataset_meta"):
            self.assertEqual(self.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)

    def test_missing_master_data_rejects_entire_import(self):
        with self.assertRaisesRegex(ValueError, "master data missing"):
            IMPORTER.import_snapshot(self.db, self.snapshot, self.basic[:-1], apply=True)
        self.assertEqual(self.storage.count_securities(), 0)
        self.assertEqual(self.storage.count_rows("index_constituents"), 0)

    def test_wrong_count_duplicate_and_wrong_board_are_rejected(self):
        for change in ("short", "duplicate", "wrong_board"):
            snapshot = copy.deepcopy(self.snapshot)
            rows = snapshot["indices"][0]["constituents"]
            if change == "short":
                rows.pop()
            elif change == "duplicate":
                rows[-1] = rows[0]
            else:
                rows[0]["code"] = "sh.600000"
            with self.subTest(change=change), self.assertRaises(ValueError):
                IMPORTER.validate_snapshot(snapshot)

    def test_failed_write_rolls_back_securities_and_versions(self):
        self.db.execute("""CREATE TRIGGER reject_import BEFORE INSERT ON index_constituents
                           BEGIN SELECT RAISE(ABORT, 'test failure'); END""")
        self.db.commit()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "test failure"):
            IMPORTER.import_snapshot(self.db, self.snapshot, self.basic, apply=True)
        self.assertEqual(self.storage.count_securities(), 0)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM security_versions").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
