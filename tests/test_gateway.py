import os
import queue
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch

from baostock_runner.config import Settings
from baostock_runner.gateway import BaoStockGateway, Job, ReconnectableFailure


class _FakeResult:
    def __init__(self, error_code="0", error_msg="", rows=None, fields=None):
        self.error_code = error_code
        self.error_msg = error_msg
        self._rows = rows or []
        self.fields = fields or ["date", "code", "close"]
        self._idx = 0

    def next(self):
        if self._idx < len(self._rows):
            self._idx += 1
            return True
        return False

    def get_row_data(self):
        return [self._rows[self._idx - 1].get(field) for field in self.fields]


class _FakeBS:
    """Minimal stand-in for the real baostock module to test reconnect paths."""

    def __init__(self):
        self.login_count = 0
        self.logout_count = 0
        self.fail_queries = 0

    def login(self, user_id="", password=""):
        self.login_count += 1
        return _FakeResult()

    def logout(self):
        self.logout_count += 1

    def is_login(self):
        return True

    def query_stock_basic(self, code=""):
        return _FakeResult()

    def query_history_k_data_plus(self, **params):
        if self.fail_queries > 0:
            self.fail_queries -= 1
            return _FakeResult(error_code="999999", error_msg="simulated failure")
        return _FakeResult(rows=[{"date": params["start_date"], "code": params["code"], "close": "10.0"}])


class GatewayTest(unittest.TestCase):
    def test_offline_queue_and_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=10,
                offline=True,
            )
            gateway = BaoStockGateway(settings)
            try:
                params = {"code": "sh.600000", "fields": "date,code,close", "start_date": "2026-09-15", "end_date": "2026-09-16", "frequency": "d", "adjustflag": "3"}
                first = gateway.call("query_history_k_data_plus", params)
                second = gateway.call("query_history_k_data_plus", params)
                self.assertFalse(first["cache_hit"])
                self.assertTrue(second["cache_hit"])
                self.assertEqual(gateway.storage.usage_today(), 1)
            finally:
                gateway.close()

    def test_incremental_daily_bars_reuses_local_series(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=10,
                offline=True,
            )
            gateway = BaoStockGateway(settings)
            try:
                params = {"code": "sz.000001", "fields": "date,code,close", "start_date": "2026-09-15", "end_date": "2026-09-16", "frequency": "d", "adjustflag": "3"}
                first = gateway.daily_bars(params)
                second = gateway.daily_bars(params)
                self.assertFalse(first["cache_hit"])
                self.assertTrue(second["cache_hit"])
                self.assertTrue(second["incremental"])
                self.assertEqual(second["columns"], ["date", "code", "close"])
                self.assertEqual(len(second["rows"]), 1)
                self.assertEqual(gateway.storage.usage_today(), 1)
            finally:
                gateway.close()

    def test_forward_refresh_keeps_one_price_basis_across_stored_dates(self):
        with tempfile.TemporaryDirectory() as directory:
            gateway = BaoStockGateway(Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"), offline=True,
            ))
            self.addCleanup(gateway.close)
            code, previous, latest = "sh.600000", "2026-09-15", "2026-09-16"
            gateway.storage.put_daily_bars(code, "d", "3", [{"date": previous, "close": 10}])
            gateway.storage.put_daily_bars(code, "d", "2", [
                {"date": previous, "open": 9, "high": 11, "low": 8, "close": 10, "preclose": 9, "volume": 100},
            ])
            params = {"code": code, "fields": "close", "start_date": latest, "end_date": latest,
                      "frequency": "d", "adjustflag": "2"}
            new_bar = {"date": latest, "open": 5, "high": 6, "low": 5, "close": 6, "preclose": 5}
            old_bar = {"date": previous, "open": 4.5, "high": 5.5, "low": 4, "close": 5, "preclose": 4.5}

            with patch.object(gateway, "call", side_effect=[
                {"data": [new_bar], "cache_hit": False},
                {"data": [old_bar, new_bar], "cache_hit": False},
            ]) as upstream:
                with self.assertRaisesRegex(RuntimeError, "Incomplete BaoStock forward-adjusted history"):
                    gateway.daily_bars(params)
                self.assertEqual(gateway.storage.latest_daily_bar(code, "d", "2"), previous)

                result = gateway.daily_bars(params)
                self.assertEqual(result["columns"], ["close"])
                self.assertEqual(result["rows"], [[6.0]])
                method, request = upstream.call_args.args
                self.assertEqual(method, "query_history_k_data_plus")
                self.assertEqual((request["start_date"], request["end_date"]), (previous, latest))
                self.assertEqual(request["adjustflag"], "2")
                self.assertEqual(set(request["fields"].split(",")),
                                 {"date", "code", "open", "high", "low", "close", "preclose"})
                self.assertFalse(upstream.call_args.kwargs["use_cache"])
                self.assertTrue(gateway.daily_bars(params)["cache_hit"])
                self.assertEqual(upstream.call_count, 2)

            updated = gateway.storage.get_daily_bars(code, "d", "2", previous, previous)[0]
            self.assertEqual([updated[field] for field in ("open", "high", "low", "close", "preclose", "volume")],
                             [4.5, 5.5, 4.0, 5.0, 4.5, 100.0])
            raw = gateway.storage.get_daily_bars(code, "d", "3", previous, previous)[0]
            self.assertEqual(raw["close"], 10.0)

    def test_generic_methods_are_available_offline(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=20,
                offline=True,
            )
            gateway = BaoStockGateway(settings)
            try:
                result = gateway.call("query_trade_dates", {"start_date": "2026-09-15", "end_date": "2026-09-16"})
                self.assertIn("data", result)
                result = gateway.call("query_profit_data", {"code": "sh.600000", "year": 2025, "quarter": 4})
                self.assertIn("data", result)
            finally:
                gateway.close()

    def test_credentials_must_be_a_pair(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                user_id="demo-user",
                password="",
                offline=False,
            )
            gateway = BaoStockGateway(settings)
            try:
                with self.assertRaisesRegex(RuntimeError, "must be provided together"):
                    gateway.call("query_trade_dates", {"start_date": "2026-09-15", "end_date": "2026-09-16"})
            finally:
                gateway.close()

    def _install_fake_baostock(self, fake: _FakeBS):
        module = types.ModuleType("baostock")
        module.login = fake.login
        module.logout = fake.logout
        module.is_login = fake.is_login
        module.query_stock_basic = fake.query_stock_basic
        module.query_history_k_data_plus = fake.query_history_k_data_plus
        self._saved_bs = sys.modules.get("baostock")
        sys.modules["baostock"] = module
        factory = patch.object(BaoStockGateway, "_new_sdk", return_value=module)
        factory.start()
        self.addCleanup(factory.stop)

    def tearDown(self):
        saved = getattr(self, "_saved_bs", None)
        if saved is None:
            sys.modules.pop("baostock", None)
        else:
            sys.modules["baostock"] = saved

    def test_startup_network_failure_recovers_without_restarting_worker(self):
        retry_started = threading.Event()
        allow_login = threading.Event()

        class FlakyLogin(_FakeBS):
            def login(self, user_id="", password=""):
                self.login_count += 1
                if self.login_count == 1:
                    return _FakeResult(error_code="10002007", error_msg="network receive error")
                retry_started.set()
                if not allow_login.wait(5):
                    raise AssertionError("test did not release startup retry")
                return _FakeResult()

        fake = FlakyLogin()
        self._install_fake_baostock(fake)
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                min_interval_seconds=0, retry_delays=(1,),
                                verify_after_login=True, offline=False)
            gateway = BaoStockGateway(settings)
            params = {"code": "sh.600519", "start_date": "2026-11-03"}
            try:
                with self.assertRaisesRegex(ReconnectableFailure, "10002007"):
                    gateway.call("query_history_k_data_plus", params)
                self.assertTrue(retry_started.wait(5))
                self.assertTrue(gateway.health_status()["worker_alive"])
                self.assertFalse(gateway.health_status()["ready"])
                self.assertTrue(gateway.health_status()["busy"])
                self.assertEqual(gateway.health_status()["connection_state"], "reconnecting")
                allow_login.set()
                deadline = time.monotonic() + 5
                while not gateway.health_status()["ready"] and time.monotonic() < deadline:
                    time.sleep(0.01)
                result = gateway.call("query_history_k_data_plus", params)
                self.assertEqual(result["data"][0]["date"], "2026-11-03")
                self.assertEqual(gateway.health_status()["connection_state"], "recovered")
                self.assertEqual(fake.login_count, 2)
                self.assertEqual(gateway.storage.usage_today(), 4)
            finally:
                allow_login.set()
                gateway.close()

    def test_startup_blacklist_stops_login_retries(self):
        class BlacklistedLogin(_FakeBS):
            def login(self, user_id="", password=""):
                self.login_count += 1
                return _FakeResult(error_code="10001011", error_msg="blacklisted")

        fake = BlacklistedLogin()
        self._install_fake_baostock(fake)
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                offline=False)
            gateway = BaoStockGateway(settings)
            try:
                with self.assertRaisesRegex(RuntimeError, "10001011"):
                    gateway.call("query_history_k_data_plus", {})
                gateway.worker.join(timeout=2)
                self.assertFalse(gateway.worker.is_alive())
                self.assertTrue(gateway.health_status()["circuit_breaker_open"])
                self.assertEqual(fake.login_count, 1)
            finally:
                gateway.close()

    def test_stale_session_reconnects_before_query(self):
        fake = _FakeBS()
        self._install_fake_baostock(fake)
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=100,
                max_retries=0,
                retry_delays=(),
                session_idle_timeout_seconds=0.001,  # 必然判定为过期
                verify_after_login=True,
                offline=False,
            )
            gateway = BaoStockGateway(settings)
            try:
                params = {"code": "sh.600000", "fields": "date,code,close", "start_date": "2026-09-15", "end_date": "2026-09-16", "frequency": "d", "adjustflag": "3"}
                result = gateway.call("query_history_k_data_plus", params)
                self.assertEqual(result["data"][0]["close"], "10.0")
                self.assertTrue(result["request_id"])
                # 启动登录 1 次 + 会话过期主动重连 1 次
                self.assertEqual(fake.login_count, 2)
                self.assertGreaterEqual(fake.logout_count, 1)
            finally:
                gateway.close()

    def test_query_failure_reconnects_then_succeeds(self):
        fake = _FakeBS()
        fake.fail_queries = 1  # 第一次查询失败，重连后成功
        self._install_fake_baostock(fake)
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=100,
                max_retries=0,  # 单次尝试即失败，立即进入重连路径
                retry_delays=(),
                session_idle_timeout_seconds=3600,  # 会话新鲜，仅验证失败重连
                verify_after_login=True,
                offline=False,
            )
            gateway = BaoStockGateway(settings)
            try:
                params = {"code": "sz.000001", "fields": "date,code,close", "start_date": "2026-09-15", "end_date": "2026-09-16", "frequency": "d", "adjustflag": "3"}
                result = gateway.call("query_history_k_data_plus", params)
                self.assertFalse(result["cache_hit"])
                self.assertEqual(fake.login_count, 2)  # 启动 1 + 失败重连 1
                self.assertGreaterEqual(fake.logout_count, 1)
            finally:
                gateway.close()


    # ---------- dead-loop guards & worker watchdog ----------

    def test_result_set_row_cap_breaks_dead_loop(self):
        class _InfiniteResult:
            error_code = "0"
            error_msg = ""
            fields = ["date", "code", "close"]

            def next(self):
                return True  # never ends -> simulated rs.next() dead loop

            def get_row_data(self):
                return ["2026-09-15", "sh.600000", "10.0"]

        class _InfiniteBS:
            def login(self, user_id="", password=""):
                return _FakeResult()

            def logout(self):
                pass

            def is_login(self):
                return True

            def query_stock_basic(self, code=""):
                return _FakeResult()

            def query_history_k_data_plus(self, **params):
                return _InfiniteResult()

        self._install_fake_baostock(_InfiniteBS())
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=1000,
                max_result_rows=200,
                watchdog_timeout_seconds=60,
                watchdog_enabled=False,
                offline=False,
            )
            gateway = BaoStockGateway(settings)
            try:
                with self.assertRaisesRegex(RuntimeError, "result set exceeded"):
                    gateway.call("query_history_k_data_plus", {"code": "sh.600000", "start_date": "2026-09-15", "end_date": "2026-09-16"})
                # 远端方法已实际调用，即使结果遍历失败也必须记一次尝试。
                self.assertEqual(gateway.storage.usage_today(), 3)  # startup login/validation + query attempt
            finally:
                gateway.close()

    def test_result_set_timeout_breaks_dead_loop(self):
        class _SlowInfiniteResult:
            error_code = "0"
            error_msg = ""
            fields = ["date", "code", "close"]

            def next(self):
                time.sleep(0.02)  # 每行消耗一点真实时间，触发遍历超时
                return True

            def get_row_data(self):
                return ["2026-09-15", "sh.600000", "10.0"]

        class _SlowBS:
            def login(self, user_id="", password=""):
                return _FakeResult()

            def logout(self):
                pass

            def is_login(self):
                return True

            def query_stock_basic(self, code=""):
                return _FakeResult()

            def query_history_k_data_plus(self, **params):
                return _SlowInfiniteResult()

        self._install_fake_baostock(_SlowBS())
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                daily_hard_limit=1000,
                max_result_rows=100000,  # 行数上限放宽，由遍历超时兜底
                watchdog_timeout_seconds=1,
                max_retries=0,
                retry_delays=(),
                reconnect_on_failure=False,
                watchdog_enabled=False,
                offline=False,
            )
            gateway = BaoStockGateway(settings)
            try:
                with self.assertRaises(ReconnectableFailure):
                    gateway.call("query_history_k_data_plus", {"code": "sh.600000", "start_date": "2026-09-15", "end_date": "2026-09-16"})
            finally:
                gateway.close()

    def test_watchdog_idle_worker_not_killed(self):
        """空闲不误杀：worker 未在执行 Job（_busy=False）时，即使心跳陈旧
        （正常空闲不刷新心跳），_watchdog_tick 必须返回 False。"""
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                watchdog_timeout_seconds=30,
                watchdog_enabled=False,
                offline=True,
            )
            gateway = BaoStockGateway(settings)
            try:
                # 初始状态：worker 空闲（queue 为空），不应判定为卡死
                self.assertFalse(gateway._busy)
                self.assertFalse(gateway._watchdog_tick())
                # 即使把心跳人为拨到很久以前，空闲状态仍然不是卡死
                gateway.last_heartbeat = time.monotonic() - 999
                self.assertFalse(gateway._watchdog_tick())
            finally:
                gateway.close()

    def test_watchdog_busy_stall_detected(self):
        """忙碌停滞触发：worker 正在执行 Job（_busy=True）且心跳停滞超过阈值时，
        _watchdog_tick 必须返回 True（应回收阻塞的 SDK 会话）。"""
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(
                db_path=os.path.join(directory, "data.sqlite3"),
                log_path=os.path.join(directory, "audit.jsonl"),
                min_interval_seconds=0,
                watchdog_timeout_seconds=30,
                watchdog_enabled=False,
                offline=True,
            )
            gateway = BaoStockGateway(settings)
            try:
                # 模拟 worker 正在执行：心跳很久未刷新，应触发
                gateway._busy = True
                gateway.last_heartbeat = time.monotonic() - 999
                self.assertTrue(gateway._watchdog_tick())
                # 心跳新鲜：忙碌但正常推进，不应误杀
                gateway.last_heartbeat = time.monotonic()
                self.assertFalse(gateway._watchdog_tick())
            finally:
                gateway.close()

            restarted = BaoStockGateway(settings)
            try:
                record = restarted.last_automatic_restart
                self.assertEqual(record["reason"], "worker_heartbeat_stalled")
                self.assertEqual(record["timeout_seconds"], 30)
                self.assertGreater(record["heartbeat_age_seconds"], 30)
                self.assertTrue(record["triggered_at"])
                self.assertTrue(record["restarted_at"])
            finally:
                restarted.close()
            restarted_again = BaoStockGateway(settings)
            try:
                self.assertEqual(restarted_again.last_automatic_restart, record)
            finally:
                restarted_again.close()

    def test_only_upstream_io_without_progress_is_reported_as_stalled(self):
        self._install_fake_baostock(_FakeBS())
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                min_interval_seconds=0, watchdog_enabled=False, offline=False)
            gateway = BaoStockGateway(settings)
            try:
                self.assertTrue(gateway.ready.wait(5))
                gateway.last_heartbeat = time.monotonic() - 90
                self.assertEqual(gateway.health_status()["connection_state"], "connected")
                with gateway._track_upstream("query_cash_flow_data"):
                    gateway.last_heartbeat = time.monotonic() - 65
                    health = gateway.health_status()
                    self.assertEqual(health["connection_state"], "stalled")
                    self.assertEqual(health["operation"], "query_cash_flow_data")
                    self.assertGreaterEqual(health["stalled_seconds"], 65)
                gateway._upstream_succeeded()
                self.assertEqual(gateway.health_status()["connection_state"], "recovered")
            finally:
                gateway.close()

    def test_background_budget_is_enforced_by_gateway_and_cache_is_free(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                min_interval_seconds=0, daily_hard_limit=4,
                                fetch_budget_ratio=0.25, offline=True)
            gateway = BaoStockGateway(settings)
            try:
                params = {"start_date": "2026-01-01", "end_date": "2026-01-02"}
                gateway.call("query_trade_dates", params, origin="fetcher")
                self.assertEqual(gateway.storage.download_usage_today(), 1)
                with self.assertRaisesRegex(RuntimeError, "background.*budget"):
                    gateway.call("query_all_stock", {"day": "2026-01-02"}, origin="fetcher")
                gateway.call("query_all_stock", {"day": "2026-01-02"}, origin="mcp")
                before = gateway.storage.usage_today()
                hit = gateway.call("query_trade_dates", params, origin="mcp")
                self.assertTrue(hit["cache_hit"])
                self.assertEqual(gateway.storage.usage_today(), before)
                self.assertEqual(gateway.health_status()["queue_capacity"], settings.request_queue_capacity)
            finally:
                gateway.close()

    def test_caller_deadline_does_not_cancel_running_sdk_call(self):
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                min_interval_seconds=0, daily_hard_limit=20, offline=True)
            gateway = BaoStockGateway(settings)
            entered, release, completed = threading.Event(), threading.Event(), threading.Event()
            original = gateway._execute

            def slow(bs, method, params, use_cache=True):
                entered.set()
                release.wait(2)
                value = original(bs, method, params, use_cache)
                completed.set()
                return value

            gateway._execute = slow
            try:
                with self.assertRaises(TimeoutError):
                    gateway.call("query_trade_dates", {"start_date": "2026-01-01", "end_date": "2026-01-02"},
                                 deadline_seconds=0.05)
                self.assertTrue(entered.wait(1))
                release.set()
                # 语义：调用方超时后 worker 上的 SDK 调用最终完成（不取消）。
                # 等待窗口取 5s：慢存储（如 btrfs）上 reserve_request 的 commit fsync
                # 可能耗时 >1s，且全量测试并发负载会放大延迟；等待窗只验证"最终完成"，
                # 不要求 1s 内完成，避免环境性误报。
                self.assertTrue(completed.wait(5))
                self.assertEqual(gateway.storage.usage_today(), 1)
            finally:
                release.set()
                gateway.close()

    def test_retry_attempts_are_counted_before_each_upstream_call(self):
        fake = _FakeBS()
        fake.fail_queries = 1
        self._install_fake_baostock(fake)
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(db_path=os.path.join(directory, "data.sqlite3"),
                                log_path=os.path.join(directory, "audit.jsonl"),
                                min_interval_seconds=0, daily_hard_limit=20,
                                max_retries=1, retry_delays=(), offline=False,
                                verify_after_login=True)
            gateway = BaoStockGateway(settings)
            try:
                gateway.call("query_history_k_data_plus", {"code": "sh.600000", "fields": "date,code,close",
                             "start_date": "2026-09-15", "end_date": "2026-09-16",
                             "frequency": "d", "adjustflag": "3"}, origin="fetcher")
                # startup login + verification + one failed query + its retry
                self.assertEqual(gateway.storage.usage_today(), 4)
                self.assertEqual(gateway.storage.download_usage_today(), 2)
            finally:
                gateway.close()

    def test_aged_fetcher_runs_after_foreground_burst_without_losing_foreground(self):
        gateway = object.__new__(BaoStockGateway)
        gateway.settings = Settings(background_fairness_wait_seconds=60,
                                    background_fairness_foreground_burst=10)
        gateway.jobs = queue.PriorityQueue()
        gateway._foreground_since_background = 10
        now = time.monotonic()
        bg = Job("background", {}, queue.Queue(), priority=1, origin="fetcher",
                 enqueued_at=now - 61)
        gateway.jobs.put((1, 0, bg))
        for index in range(11):
            fg = Job("foreground", {}, queue.Queue(), priority=0, origin="mcp", enqueued_at=now)
            gateway.jobs.put((0, index + 1, fg))
        selected = gateway._take_job()
        self.assertIs(selected, bg)
        self.assertEqual(gateway.jobs.qsize(), 11)


if __name__ == "__main__":
    unittest.main()
