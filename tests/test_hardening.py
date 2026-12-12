import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from baostock_runner.config import Settings
from baostock_runner.fetcher import Fetcher
from baostock_runner.gateway import BaoStockGateway
from baostock_runner.query import QueryService
from baostock_runner.research import ResearchService
from baostock_runner.sdk_process import SdkProcess
from baostock_runner.storage import Storage
from baostock_runner.timeutil import Clock
from scripts.reconcile_usage import reconcile


class RegressionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.now = datetime.fromisoformat("2026-12-11T23:59:00+08:00")
        self.clock = Clock(lambda: self.now)
        self.settings = Settings(db_path=str(self.path / "ledger.db"), log_path=str(self.path / "audit.jsonl"),
                                 offline=True, min_interval_seconds=0)
        self.g = BaoStockGateway(self.settings, clock=self.clock)
        self.addCleanup(self.g.close)
        self.s = self.g.storage
        self.code = "sh.600000"

    def test_two_midnights_and_restart(self):
        for _ in range(2):
            self.s.reserve_request("mcp", 100, 50)
            self.s.reserve_request("fetcher", 100, 50)
            self.now += timedelta(minutes=2)
            self.assertEqual(self.s.reserve_request("fetcher", 100, 50), (1, 1))
            self.now += timedelta(hours=8)
            reopened = Storage(self.settings.db_path, self.settings.log_path, clock=self.clock)
            self.assertEqual(reopened.reserve_request("mcp", 100, 50), (2, 1))
            self.now = self.now.replace(hour=23, minute=59)

    def test_reconcile_is_guarded_and_idempotent(self):
        audit = Path(self.settings.log_path)
        day = date(2026, 12, 12)
        rows = [{"timestamp": "2026-12-11T15:59:59+00:00"}] + [
            dict(timestamp="2026-12-11T16:01:00+00:00", status="attempt", request_count_today=i,
                 background_request_count_today=6, origin="fetcher" if i == 8 else "mcp") for i in (8, 9)]
        with sqlite3.connect(self.settings.db_path) as db:
            for table, values in (("usage", (7, 9)), ("download_usage", (5, 6))):
                db.executemany(f"INSERT INTO {table} VALUES (?,?)", zip(["2026-12-11", "2026-12-12"], values))
            db.commit()
            audit.write_text("\n".join(map(json.dumps, rows[:2])))
            with self.assertRaises(RuntimeError):
                reconcile(db, audit, day, True)
            audit.write_text("\n".join(map(json.dumps, rows)))
            self.assertEqual(reconcile(db, audit, day, True)["corrected"], (2, 1))
            self.assertEqual(reconcile(db, audit, day, True)["unchanged"], (2, 1))

    def test_close_only_and_weekend_and_stale(self):
        self.s.put_securities([dict(code=self.code, status="1")])
        self.s.put_trade_calendar([dict(calendar_date=f"2026-12-{n}", is_trading_day=n in (11, 14, 15))
                                   for n in range(11, 16)])
        for day in ["2026-12-11", "2026-12-14"]:
            res = self.g.daily_bars(dict(code=self.code, fields="close", start_date=day, end_date=day,
                                         frequency="d", adjustflag="3"))
            self.assertEqual(res["rows"], [[10.]])
        query = QueryService(self.g)
        data = query.daily(self.code, "2026-12-11", "2026-12-14")
        self.assertEqual(data["coverage"]["status"], "complete")
        self.now += timedelta(days=4)
        self.assertTrue(query.latest([self.code])["metadata"]["stale"])

    def test_first_observed_after_shanghai_midnight(self):
        self.now += timedelta(minutes=2)
        d = "2026-12-11"
        self.s.put_daily_bars(self.code, "d", "1", [dict(date=d, close=10)])
        self.assertFalse(self.s.get_daily_bars_asof(self.code, "d", "1", d, d, d))
        self.s.put_index_constituents("hs300", d, [{"code": self.code}])
        service = ResearchService(self.s)
        self.assertEqual(service.universe(d)["quality"], "revised_history")
        self.s.put_financials("profit", self.code, 2026, 3, {"roeAvg": 12})
        with self.s._session() as db:
            self.assertIsNone(service._finance(db, self.code, "profit", "roeAvg", d, "point_in_time")[0])

    def test_refresh_preserves_imports_and_closes_delisted_work(self):
        self.s.put_securities([dict(code=c, status="1") for c in (self.code, "sz.000001")])
        self.s.put_index_constituents("hs300", "2026-12-11", [{"code": "sz.002294"}])
        key = self.code + "|1|2026-12-11"
        self.s.job_upsert("daily_bars_gap", key, "waiting_data")
        fetcher = Fetcher(self.g, self.settings)
        with patch.object(fetcher, "_bounded_call", return_value={"data": [
            dict(code=self.code, status="0", outDate="2026-10-19"), dict(code="sz.002294", status="1")]}):
            fetcher._fetch_universe_init()
        self.assertEqual(set(self.s.get_securities_codes()), {"sz.000001", "sz.002294"})
        self.assertEqual(self.s.job_status("daily_bars_gap", key), "excluded")
        self.assertEqual(self.s.get_meta("securities")["detail"], "hs300 count=1 pool=3 changed=2 asof=2026-12-11")
        self.assertEqual(fetcher.state["total"], 3)

    def test_first_quarter_rechecks_previous_year_final_quarter(self):
        self.now = datetime.fromisoformat("2027-04-05T12:00:00+08:00")
        self.s.put_financials("profit", self.code, 2026, 4, {"roeAvg": 12})
        self.s.job_upsert("financials", self.code + "|2026Q4|profit", "succeeded")
        self.now += timedelta(days=2)
        self.assertTrue(Fetcher(self.g, self.settings)._financial_job_due("profit", self.code, 2026, 4)[0])

    def test_failed_finance_honours_retry_time(self):
        self.s.job_upsert("financials", self.code + "|2026Q3|profit", "retryable_failed",
                          next_retry_at="2026-12-12T02:00:00+00:00")
        self.assertFalse(Fetcher(self.g, self.settings)._financial_job_due("profit", self.code, 2026, 3)[0])

    def test_stock_basic_returns_numeric_active_and_delisted(self):
        import subprocess
        import sys
        env = dict(os.environ, BAOSTOCK_OFFLINE="true", BAOSTOCK_DB_PATH=str(self.path / "basic.db"),
                   BAOSTOCK_LOG_PATH=str(self.path / "basic.log"))
        subprocess.run([sys.executable, "-c", """
import baostock_runner.server as s
s.gateway.call = lambda *a, **kw: dict(data=[dict(status="1"), dict(status="0")])
assert [r["status"] for r in s.get_stock_basic()["data"]] == ["1"]
assert [r["status"] for r in s.get_stock_basic(status="D")["data"]] == ["0"]
assert len(s.get_stock_basic(status="")["data"]) == 2
"""], env=env, check=True, timeout=40)

    def test_sdk_stall_terminates_child_only_and_relogs(self):
        # A real disposable Python process loads a fixture SDK. No network or NAS files.
        (self.path / "baostock.py").write_text("""
from types import SimpleNamespace
import time
def login():
    return SimpleNamespace(error_code='0', error_msg='')
def query_hang():
    time.sleep(20)
def query_stock_basic():
    return SimpleNamespace(error_code='0', error_msg='', fields=['code'], next=lambda:False)
""")
        sdk = SdkProcess(1, 10)
        self.addCleanup(sdk.close)
        with patch.dict(os.environ, {"PYTHONPATH": str(self.path)}):
            self.assertEqual(sdk.login().error_code, "0")
            with self.assertRaises(ConnectionError):
                sdk.query_hang()
            self.assertFalse(sdk.is_login())
            self.assertEqual(self.s.count_securities(), 0)
            self.assertEqual(sdk.login().error_code, "0")
            self.assertFalse(sdk.query_stock_basic().next())
