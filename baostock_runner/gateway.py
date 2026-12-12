from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
import hashlib
import heapq
import itertools
import json
import os
from pathlib import Path
import queue
import socket
import threading
import tempfile
import time
import uuid
from typing import Any
from weakref import WeakValueDictionary

from .config import Settings
from .storage import Storage
from .sdk_process import SdkProcess
from .timeutil import Clock


BLACKLIST_CODE = "10001011"
# BaoStock SDK socket, connect, send, and receive errors. Authentication and
# other service errors are terminal during startup.
LOGIN_NETWORK_CODES = frozenset(str(code) for code in range(10002001, 10002009))
# 网络层异常：连接被重置/超时/拒绝。出现这类异常时应重连而非盲目重试原会话。
RECONNECTABLE_NETWORK_EXC = (ConnectionError, socket.timeout, BrokenPipeError, OSError)


class ReconnectableFailure(RuntimeError):
    """BaoStock 查询在重试耗尽后仍失败，可能通过重连恢复（非黑名单、非纯参数错误）。"""


SUPPORTED_METHODS = {
    "query_history_k_data_plus", "query_trade_dates", "query_all_stock",
    "query_stock_basic", "query_stock_industry", "query_profit_data",
    "query_growth_data", "query_balance_data", "query_cash_flow_data",
    "query_operation_data", "query_dupont_data",
    "query_dividend_data", "query_adjust_factor",
    "query_hs300_stocks", "query_sz50_stocks", "query_zz500_stocks",
    # C-01: 按日批量接口（全 A 股某日行情）。仅允许白名单方法，不增加任意远端入口。
    "query_daily_history_k_AStock",
}


@dataclass
class Job:
    method: str
    params: dict[str, Any]
    result: queue.Queue
    # False = 绕过参数缓存（后台 fetcher 使用，确保拿到远端最新数据且不污染 cache）。
    use_cache: bool = True
    # 队列优先级：0 = MCP 查询（最高，插队）；1 = 后台 fetcher（让位）。
    # worker 始终优先取优先级最小的 Job。
    priority: int = 0
    origin: str = "mcp"
    request_id: str = ""
    deadline: float = 0.0
    enqueued_at: float = 0.0


class BaoStockGateway:
    """All BaoStock calls happen in this one worker thread and one session."""
    def __init__(self, settings: Settings | None = None, clock: Clock | None = None):
        self.settings = settings or Settings()
        # A-01: 可注入时钟（业务日 Asia/Shanghai、审计 UTC），传给 Storage/Fetcher。
        # 测试可传假时钟推进日期/预算日；默认使用真实时钟。
        self.clock: Clock = clock or Clock()
        self.storage = Storage(self.settings.db_path, self.settings.log_path,
                               clock=self.clock, settings=self.settings)
        # 优先级队列：MCP 查询（priority=0）总排到 fetcher（priority=1）前面；
        # 同优先级用递增序号保证 FIFO，不比较 Job 对象本身。
        self.jobs: queue.PriorityQueue = queue.PriorityQueue(maxsize=max(1, self.settings.request_queue_capacity))
        self._seq = itertools.count()
        self._closed = False
        self._queue_lock = threading.Lock()
        self._forward_refresh_locks = WeakValueDictionary()
        self._foreground_since_background = 0
        self._active_job: Job | None = None
        self.stop_event = threading.Event()
        self.breaker = threading.Event()
        self.ready = threading.Event()
        self.startup_error: Exception | None = None
        # 会话保活：记录最后一次成功活动的时间（monotonic），超时则主动重连。
        self.last_activity = time.monotonic()
        self.session_lock = threading.Lock()
        # worker 心跳：worker 每处理一个 Job（以及大数据量遍历中定期）刷新。
        # 上游阻塞时仅回收独立 SDK 进程。
        self.last_heartbeat = time.monotonic()
        # 忙碌标志：仅在上游登录或执行 Job 时才要求刷新心跳。
        # 空闲（队列为空）是正常状态而非卡死，否则 watchdog 会周期性误杀空闲进程。
        self._busy = False
        self._upstream_operation: str | None = None
        self._upstream_state = "offline" if self.settings.offline else "connecting"
        self._last_upstream_success_at: str | None = None
        self._recovered_at: str | None = None
        self._restart_path = Path(self.settings.db_path).with_suffix(".watchdog.json")
        self.last_automatic_restart = self._load_automatic_restart()
        self._sdk = None
        self.worker = threading.Thread(target=self._worker, name="baostock-single-worker", daemon=True)
        self.worker.start()
        self.watchdog = None
        if self.settings.watchdog_enabled:
            self.watchdog = threading.Thread(
                target=self._watchdog_loop, name="baostock-watchdog", daemon=True
            )
            self.watchdog.start()

    def close(self):
        with self._queue_lock:
            if self._closed:
                return
            self._closed = True
            self.stop_event.set()
            while True:
                try:
                    _, _, job = self.jobs.get_nowait()
                except queue.Empty:
                    break
                if job is not None:
                    self._finish(job, False, RuntimeError("BaoStock gateway is shutting down"), "shutdown")
            self.jobs.put_nowait((-1, next(self._seq), None))
        if self._sdk is not None:
            self._sdk.abort()
        self.worker.join(timeout=10)
        if self.watchdog is not None:
            self.watchdog.join(timeout=2)

    def call(self, method: str, params: dict[str, Any], use_cache: bool = True, priority: int = 0,
             origin: str | None = None, request_id: str | None = None,
             deadline_seconds: float | None = None) -> dict[str, Any]:
        origin = origin or ("fetcher" if priority > 0 else "mcp")
        if origin not in {"mcp", "dashboard", "fetcher", "maintenance"}:
            raise ValueError("origin must be mcp, dashboard, fetcher, or maintenance")
        priority = 1 if origin == "fetcher" else 0
        request_id = request_id or uuid.uuid4().hex
        default_deadline = (self.settings.background_request_deadline_seconds if origin == "fetcher"
                            else self.settings.foreground_request_deadline_seconds)
        request_deadline_seconds = max(0.001, deadline_seconds if deadline_seconds is not None else default_deadline)
        deadline = time.monotonic() + request_deadline_seconds
        if self._closed:
            raise RuntimeError("BaoStock gateway is shutting down")
        if not self.ready.wait(timeout=min(15, max(0.001, deadline - time.monotonic()))):
            raise TimeoutError("BaoStock worker did not become ready before the request deadline")
        startup_error = self.startup_error
        if startup_error is not None:
            raise startup_error
        if self.breaker.is_set():
            raise RuntimeError("BaoStock circuit breaker is open; manual intervention required")
        key = hashlib.sha256(json.dumps({"method": method, "params": params}, sort_keys=True).encode()).hexdigest()
        if use_cache:
            cached = self.storage.get_cache(key)
            if cached is not None and not cached["stale"]:
                self.storage.audit({"interface": method, **params, "cache_hit": True, "request_count_today": self.storage.usage_today_conservative(), "error_code": "0", "origin": origin, "request_id": request_id, "status": "cache_hit", "stale": False}, self.settings.audit_log_max_bytes)
                return {"data": cached["payload"], "cache_hit": True,
                        "request_count_today": self.storage.usage_today_conservative(),
                        "request_id": request_id, "stale": False}
        result: queue.Queue = queue.Queue(maxsize=1)
        job = Job(method, params, result, use_cache, priority, origin, request_id, deadline, time.monotonic())
        try:
            with self._queue_lock:
                if self._closed:
                    raise RuntimeError("BaoStock gateway is shutting down")
                self.jobs.put_nowait((priority, next(self._seq), job))
        except queue.Full as exc:
            self._finish(job, False, RuntimeError("BaoStock request queue is full"), "queue_full")
            raise RuntimeError("BaoStock request queue is full") from exc
        try:
            ok, value = result.get(timeout=max(0.001, deadline - time.monotonic()))
        except queue.Empty as exc:
            self.storage.audit({"interface": method, **params, "origin": origin, "request_id": request_id,
                                "status": "caller_timeout", "deadline_seconds": request_deadline_seconds},
                               self.settings.audit_log_max_bytes)
            raise TimeoutError(f"BaoStock request {request_id} exceeded its deadline; running SDK call may continue") from exc
        if not ok:
            # A-04: 上游故障（重试耗尽/重连失败/预算不足等）时，若存在本地缓存
            # （含过期 stale），返回本地数据并标记 stale 与远端错误，不阻塞本地读取。
            exc = value
            if use_cache:
                cached = self.storage.get_cache(key)
                if cached is not None:
                    self.storage.audit({"interface": method, **params, "origin": origin,
                                        "request_id": request_id, "status": "stale_fallback",
                                        "error_type": type(exc).__name__,
                                        "error": str(exc)[:1000], "stale": cached["stale"]},
                                       self.settings.audit_log_max_bytes)
                    return {
                        "data": cached["payload"],
                        "cache_hit": True,
                        "request_count_today": self.storage.usage_today_conservative(),
                        "request_id": request_id,
                        "stale": True,
                        "upstream_error": str(exc),
                        "upstream_error_type": type(exc).__name__,
                    }
            raise value
        value["request_id"] = request_id
        return value

    def _finish(self, job: Job, ok: bool, value: Any, status: str):
        event = {"interface": job.method, **job.params, "origin": job.origin, "request_id": job.request_id,
                 "status": status, "error_type": None if ok else type(value).__name__,
                 "error": None if ok else str(value)[:1000]}
        self.storage.audit(event, self.settings.audit_log_max_bytes)
        try:
            job.result.put_nowait((ok, value))
        except queue.Full:
            pass

    def _take_job(self):
        """Priority dequeue with bounded starvation for long-waiting fetcher jobs."""
        item = self.jobs.get(timeout=0.2)
        _, _, first = item
        if first is None or first.priority > 0:
            if first is not None:
                self._foreground_since_background = 0
            return first
        if self._foreground_since_background < max(1, self.settings.background_fairness_foreground_burst):
            self._foreground_since_background += 1
            return first
        cutoff = time.monotonic() - self.settings.background_fairness_wait_seconds
        with self.jobs.mutex:
            eligible = [(entry[2].enqueued_at, index, entry) for index, entry in enumerate(self.jobs.queue)
                        if entry[2] is not None and entry[2].origin == "fetcher" and entry[2].enqueued_at <= cutoff]
            if not eligible:
                return first
            _, index, selected = min(eligible)
            self.jobs.queue[index] = self.jobs.queue[-1]
            self.jobs.queue.pop()
            self.jobs.queue.append(item)
            heapq.heapify(self.jobs.queue)
            self._foreground_since_background = 0
            return selected[2]

    def daily_bars(self, params: dict[str, Any], use_cache: bool = True, priority: int = 0,
                   force_refresh: bool = False, origin: str | None = None) -> dict[str, Any]:
        """Read local daily bars and fetch missing ranges from BaoStock.

        A-02：force_refresh=True 时同时绕过参数缓存（use_cache 视为 False）与
        事实表"已覆盖"短路（即使本地已到 end_date 也全区间重查）。
        前复权远端请求还会重拉已缓存日期，以统一更新历史价格的复权基准。
        写入采用字段级合并（storage.put_daily_bars merge=True），窄字段刷新不丢旧字段。
        """
        code, frequency, adjustflag = params["code"], params["frequency"], params["adjustflag"]
        start_date, end_date = params["start_date"], params["end_date"]
        columns = [field.strip() for field in params["fields"].split(",")]
        forward = frequency == "d" and adjustflag == "2"
        lock = nullcontext()
        if forward:
            with self._queue_lock:
                # Keep a stock's read, fetch and write in order across MCP, HTTP and fetcher.
                lock = self._forward_refresh_locks.setdefault(code, threading.Lock())

        with lock:
            local = self.storage.get_daily_bars(code, frequency, adjustflag, start_date, end_date)
            days = self.storage.trading_days(start_date, end_date)
            missing = set(days).difference(row["date"] for row in local)
            # A partial projection or an interior gap must not be hidden by a recent tail.
            incomplete = bool(missing) or any(
                row.get("tradestatus") != "0" and any(row.get(key) is None for key in columns)
                for row in local)
            if forward:
                stored_dates = self.storage.get_daily_bar_dates(code, frequency, adjustflag)
                query_params = self._forward_daily_query(params, columns, stored_dates, bool(local), force_refresh or incomplete)
            else:
                latest = self.storage.latest_daily_bar(code, frequency, adjustflag)
                if force_refresh or latest is None or not local or incomplete:
                    query_params = params
                elif latest < end_date:
                    query_params = dict(params, start_date=latest)
                else:
                    query_params = None
            fetched = stale = False
            if query_params is not None:
                if not forward:
                    fields = dict.fromkeys(["date", "code", *columns])
                    query_params = dict(query_params, fields=",".join(fields))
                result = self.call("query_history_k_data_plus", query_params,
                                   use_cache=use_cache and not (force_refresh or forward),
                                   priority=priority, origin=origin)
                new_rows = result["data"]
                stale = bool(result.get("stale"))
                if forward and set(stored_dates).difference(row.get("date") for row in new_rows):
                    raise RuntimeError(f"Incomplete BaoStock forward-adjusted history for {code}")
                if not stale:
                    self.storage.put_daily_bars(code, frequency, adjustflag, new_rows, merge=True)
                fetched = not result["cache_hit"]
                local = self.storage.get_daily_bars(code, frequency, adjustflag, start_date, end_date)
        rows = [[row.get(field) for field in columns] for row in local]
        return {
            "code": code,
            "frequency": frequency,
            "adjustflag": adjustflag,
            "columns": columns,
            "rows": rows,
            "cache_hit": not fetched,
            "stale": stale,
            "incremental": True,
            "force_refresh": force_refresh,
            "request_count_today": self.storage.usage_today_conservative(),
        }

    @staticmethod
    def _forward_daily_query(params: dict[str, Any], columns: list[str], stored_dates: list[str],
                             has_local_rows: bool, force_refresh: bool) -> dict[str, Any] | None:
        # Ex-rights events can revise every older price. Refresh the cached span
        # together and update all price fields even for a narrow output projection.
        start, end = params["start_date"], params["end_date"]
        if stored_dates:
            if not force_refresh and has_local_rows and stored_dates[0] <= start and end <= stored_dates[-1]:
                return None
            start = min(start, stored_dates[0])
            end = max(end, stored_dates[-1])
        fields = dict.fromkeys(["date", "code", "open", "high", "low", "close", "preclose", *columns])
        return dict(params, fields=",".join(fields), start_date=start, end_date=end)

    def _new_sdk(self):
        timeout = max(1, min(90, self.settings.watchdog_timeout_seconds,
                             int(self.settings.foreground_request_deadline_seconds / 2)))
        self._sdk = SdkProcess(timeout, self.settings.max_result_rows)
        return self._sdk

    def _worker(self):
        bs = None
        logged_in = False
        try:
            if not self.settings.offline:
                if bool(self.settings.user_id) != bool(self.settings.password):
                    raise RuntimeError("BAOSTOCK_USER_ID and BAOSTOCK_PASSWORD must be provided together")
                bs = self._new_sdk()
                logged_in = self._login_at_startup(bs)
                if not logged_in:
                    return
            self.ready.set()
            while True:
                try:
                    job = self._take_job()
                except queue.Empty:
                    if self.stop_event.is_set():
                        break
                    continue
                if job is None:
                    break
                if time.monotonic() >= job.deadline:
                    self._finish(job, False, TimeoutError("BaoStock request expired while queued"), "expired")
                    continue
                self._busy = True
                self._active_job = job
                self._beat()
                try:
                    value = self._execute_robust(bs, job.method, job.params, job.use_cache)
                    self._finish(job, True, value, "succeeded")
                except Exception as exc:
                    self._finish(job, False, exc, "failed")
                finally:
                    self._active_job = None
                    self._busy = False
        except Exception as exc:
            self.startup_error = exc
            self.ready.set()
            self.storage.audit({"interface": "gateway_startup", "origin": "maintenance",
                                "request_id": "gateway-session", "status": "failed",
                                "error_type": type(exc).__name__, "error": str(exc)[:1000]},
                               self.settings.audit_log_max_bytes)
            while True:
                try:
                    _, _, job = self.jobs.get_nowait()
                except queue.Empty:
                    break
                if job is not None:
                    self._finish(job, False, exc, "startup_failed")
        finally:
            try:
                if logged_in and bs is not None and (not self._sdk or bs.is_login()):
                    bs.logout()
            except Exception:
                pass
            finally:
                if self._sdk is not None:
                    self._sdk.close()

    def _login_at_startup(self, bs) -> bool:
        """Retry transient failures in the single worker while SQLite stays available."""
        delays = self.settings.retry_delays or (5, 30, 120)
        attempt = 0
        while not self.stop_event.is_set():
            logged_in = False
            self._beat()
            self._busy = True
            try:
                self._record_attempt("session_login", {}, "login")
                with self._track_upstream("session_login"):
                    login = (bs.login(user_id=self.settings.user_id, password=self.settings.password)
                             if self.settings.user_id else bs.login())
                self._check_startup_response(login, "login")
                logged_in = True
                if self.settings.verify_after_login:
                    self._beat()
                    self._record_attempt("query_stock_basic", {"code": "sh.000001"}, "login_verification")
                    with self._track_upstream("login_verification"):
                        self._check_startup_response(bs.query_stock_basic(code="sh.000001"), "post-login verification")
                self.last_activity = time.monotonic()
                self.startup_error = None
                self._upstream_succeeded()
                return True
            except Exception as exc:
                if logged_in:
                    try:
                        with self._track_upstream("session_logout"):
                            bs.logout()
                    except Exception:
                        pass
                if not isinstance(exc, (ReconnectableFailure, *RECONNECTABLE_NETWORK_EXC)):
                    raise
                self._upstream_state = "reconnecting"
                self.startup_error = exc
                self.ready.set()  # Let upstream callers fail promptly until a retry succeeds.
            finally:
                self._busy = False
            delay = max(1, delays[min(attempt, len(delays) - 1)])
            self.storage.audit({"interface": "gateway_startup", "origin": "maintenance",
                                "request_id": "gateway-session", "status": "retrying",
                                "retry_in_seconds": delay, "error": str(self.startup_error)[:1000]},
                               self.settings.audit_log_max_bytes)
            attempt += 1
            self.stop_event.wait(delay)
        return False

    def _check_startup_response(self, response, operation: str) -> None:
        code = response.error_code
        if code == "0":
            return
        if code == BLACKLIST_CODE:
            self.breaker.set()
        message = f"BaoStock {operation} failed: {code} {response.error_msg}"
        if code in LOGIN_NETWORK_CODES:
            raise ReconnectableFailure(message)
        raise RuntimeError(message)

    def _beat(self):
        """刷新 worker 心跳（watchdog 据此判断 worker 是否卡死）。"""
        self.last_heartbeat = time.monotonic()

    @contextmanager
    def _track_upstream(self, operation: str):
        self._beat()
        self._upstream_operation = operation
        try:
            yield
        finally:
            if self._upstream_state in {"connecting", "connected", "recovered"} and self._upstream_stall_seconds() is not None:
                self._upstream_state = "unavailable"
            self._upstream_operation = None
            self._beat()

    def _upstream_stall_seconds(self) -> int | None:
        if not self._upstream_operation:
            return None
        age = time.monotonic() - self.last_heartbeat
        threshold = min(60, max(30, self.settings.watchdog_timeout_seconds))
        return int(age) if age >= threshold else None

    def _upstream_succeeded(self) -> None:
        now = self.clock.now_utc().isoformat()
        self._last_upstream_success_at = now
        if self._upstream_state in {"reconnecting", "retrying", "unavailable"}:
            self._recovered_at = now
        self._upstream_state = "recovered" if self._recovered_at else "connected"

    def _write_automatic_restart(self, record: dict[str, Any]) -> None:
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self._restart_path.parent,
                                             prefix=self._restart_path.name + ".", delete=False) as target:
                temp_path = Path(target.name)
                json.dump(record, target)
            temp_path.replace(self._restart_path)
        except OSError as exc:
            print(f"[watchdog] Unable to save restart record: {exc}", flush=True)
        finally:
            if temp_path is not None:
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _load_automatic_restart(self) -> dict[str, Any] | None:
        try:
            record = json.loads(self._restart_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(record, dict) or record.get("reason") != "worker_heartbeat_stalled" or not record.get("triggered_at"):
            return None
        if not record.get("restarted_at"):
            record["restarted_at"] = self.clock.now_utc().isoformat()
            self._write_automatic_restart(record)
            if not self.settings.offline:
                self._upstream_state = "reconnecting"
        return record

    def _watchdog_tick(self) -> bool:
        """单次看门狗判定：worker 心跳停滞是否超过阈值（True = 应终止进程）。"""
        timeout = max(30, self.settings.watchdog_timeout_seconds)
        try:
            if not self._busy:
                # 等待任务或登录退避时，心跳无需刷新。
                return False
            idle = time.monotonic() - self.last_heartbeat
            if idle > timeout and (self._sdk is None or self._upstream_operation):
                job = self._active_job
                operation = self._upstream_operation or (job.method if job else "gateway_startup")
                print(
                    f"[watchdog] CRITICAL: gateway worker heartbeat stalled for {idle:.0f}s "
                    f"(> {timeout}s). Recycling isolated SDK session.",
                    flush=True,
                )
                self._write_automatic_restart({
                    "reason": "worker_heartbeat_stalled",
                    "operation": operation,
                    "heartbeat_age_seconds": round(idle),
                    "timeout_seconds": timeout,
                    "triggered_at": self.clock.now_utc().isoformat(),
                })
                return True
        except Exception:
            pass
        return False

    def _watchdog_loop(self):
        """Interrupt blocked SDK I/O without killing the ASGI or research workers."""
        interval = max(5, self.settings.watchdog_check_interval_seconds)
        while not self.stop_event.is_set():
            if self._watchdog_tick() and self._sdk is not None:
                self._sdk.abort()
                self._beat()
            self.stop_event.wait(interval)

    def _session_fresh(self) -> bool:
        """距上一次成功活动是否仍在会话空闲超时阈值内。"""
        return (time.monotonic() - self.last_activity) < self.settings.session_idle_timeout_seconds

    def _reconnect(self, bs) -> None:
        """主动重建 BaoStock 会话：logout -> login -> 轻量查询验证。"""
        self._upstream_state = "reconnecting"
        try:
            with self.session_lock:
                try:
                    if bs is not None and bs.is_login():
                        with self._track_upstream("session_logout"):
                            bs.logout()
                except Exception:
                    pass
                if self.stop_event.wait(1):
                    raise RuntimeError("gateway is shutting down")
                self._record_attempt("session_login", {}, "relogin")
                with self._track_upstream("session_login"):
                    login = (bs.login(user_id=self.settings.user_id, password=self.settings.password)
                             if self.settings.user_id else bs.login())
                if login.error_code != "0":
                    if login.error_code == BLACKLIST_CODE:
                        self.breaker.set()
                    raise RuntimeError(f"BaoStock re-login failed: {login.error_code} {login.error_msg}")
                if self.settings.verify_after_login:
                    self._record_attempt("query_stock_basic", {"code": "sh.000001"}, "login_verification")
                    with self._track_upstream("login_verification"):
                        rs = bs.query_stock_basic(code="sh.000001")
                    if rs.error_code != "0":
                        raise RuntimeError(f"BaoStock post-login verification failed: {rs.error_code} {rs.error_msg}")
                self.last_activity = time.monotonic()
        except Exception:
            self._upstream_state = "unavailable"
            raise
        self._upstream_succeeded()

    def _record_attempt(self, method: str, params: dict[str, Any], operation: str = "query"):
        job = self._active_job
        origin = job.origin if job else "maintenance"
        request_id = job.request_id if job else "gateway-session"
        total_limit = self.settings.daily_hard_limit
        background_limit = max(0, min(total_limit, int(total_limit * self.settings.fetch_budget_ratio)))
        try:
            total, background = self.storage.reserve_request(origin, total_limit, background_limit)
        except Exception as exc:
            self.storage.audit({"interface": method, **params, "origin": origin, "request_id": request_id,
                                "operation": operation, "status": "attempt_rejected", "error_type": type(exc).__name__,
                                "error": str(exc)[:1000]}, self.settings.audit_log_max_bytes)
            raise
        self.storage.audit({"interface": method, **params, "origin": origin, "request_id": request_id,
                            "operation": operation, "status": "attempt", "request_count_today": total,
                            "background_request_count_today": background}, self.settings.audit_log_max_bytes)

    def health_status(self) -> dict[str, Any]:
        worker_alive = self.worker.is_alive()
        breaker_open = self.breaker.is_set()
        operation = self._upstream_operation
        stalled_seconds = None
        connection_state = self._upstream_state
        if self._closed or (not self.settings.offline and (breaker_open or not worker_alive)):
            connection_state = "unavailable"
        elif not self.settings.offline:
            stalled_seconds = self._upstream_stall_seconds()
            if stalled_seconds is not None:
                connection_state = "stalled"
        return {
            "healthy": self.ready.is_set() and self.startup_error is None and worker_alive,
            "ready": self.ready.is_set() and self.startup_error is None and not breaker_open,
            "worker_alive": worker_alive,
            "circuit_breaker_open": breaker_open,
            "queue_length": self.jobs.qsize(),
            "queue_capacity": self.jobs.maxsize,
            "busy": self._busy,
            "closed": self._closed,
            "connection_state": connection_state,
            "operation": operation,
            "stalled_seconds": stalled_seconds,
            "last_successful_contact_at": self._last_upstream_success_at,
            "recovered_at": self._recovered_at,
        }

    def _execute_robust(self, bs, method: str, p: dict[str, Any], use_cache: bool = True):
        """健壮执行路径：先保证会话新鲜，失败后视类型重连一轮再试。"""
        if self.storage.usage_today_conservative() >= self.settings.daily_hard_limit:
            raise RuntimeError("Daily BaoStock request hard limit reached")
        if self.settings.offline:
            return self._execute(bs, method, p, use_cache)
        if not self._session_fresh() or (self._sdk is not None and not bs.is_login()):
            self._reconnect(bs)
        try:
            return self._execute(bs, method, p, use_cache)
        except (ReconnectableFailure, *RECONNECTABLE_NETWORK_EXC):
            if not (self.settings.reconnect_on_failure and not self.breaker.is_set()):
                self._upstream_state = "unavailable"
                raise
            self._reconnect(bs)
            try:
                return self._execute(bs, method, p, use_cache)
            except (ReconnectableFailure, *RECONNECTABLE_NETWORK_EXC):
                self._upstream_state = "unavailable"
                raise

    def _execute(self, bs, method: str, p: dict[str, Any], use_cache: bool = True):
        if self.settings.offline:
            self._record_attempt(method, p, "offline_simulation")
            count = self.storage.usage_today_conservative()
            fields = [field.strip() for field in p.get("fields", "date,code").split(",")]
            # 离线模拟行：code 用代码、date 用 start_date、其余字段用合法数值，
            # 避免日期字符串被 _number 转浮点失败（A-02 字段提升测试依赖）。
            row = {}
            for field in fields:
                if field == "code":
                    row[field] = p.get("code", "")
                elif field == "date":
                    row[field] = p.get("start_date", "")
                else:
                    row[field] = "10.0"
            rows = [row]
        else:
            time.sleep(self.settings.min_interval_seconds)
            fn = getattr(bs, method, None)
            if fn is None or method not in SUPPORTED_METHODS:
                raise ValueError(f"Unsupported BaoStock method: {method}")
            rs = None
            attempts = self.settings.max_retries + 1
            for attempt in range(attempts):
                self._record_attempt(method, p, f"query_attempt_{attempt + 1}")
                try:
                    with self._track_upstream(method):
                        rs = fn(**p)
                except Exception as exc:
                    self.storage.audit({"interface": method, **p,
                                        "origin": self._active_job.origin if self._active_job else "maintenance",
                                        "request_id": self._active_job.request_id if self._active_job else "gateway-session",
                                        "operation": f"query_attempt_{attempt + 1}", "status": "exception",
                                        "error_type": type(exc).__name__, "error": str(exc)[:1000]}, self.settings.audit_log_max_bytes)
                    if self._sdk is not None and not bs.is_login():
                        raise ReconnectableFailure(f"SDK disconnected during {method}") from exc
                    if not isinstance(exc, RECONNECTABLE_NETWORK_EXC) or attempt + 1 == attempts:
                        raise
                    self._upstream_state = "retrying"
                    delay = self.settings.retry_delays[min(attempt, len(self.settings.retry_delays) - 1)] if self.settings.retry_delays else 5
                    time.sleep(delay)
                    continue
                if rs.error_code == "0":
                    break
                if rs.error_code == BLACKLIST_CODE:
                    self.breaker.set()
                    raise RuntimeError(f"BaoStock query failed: {rs.error_code} {rs.error_msg}")
                self.storage.audit({"interface": method, **p,
                                    "origin": self._active_job.origin if self._active_job else "maintenance",
                                    "request_id": self._active_job.request_id if self._active_job else "gateway-session",
                                    "operation": f"query_attempt_{attempt + 1}", "status": "upstream_error",
                                    "error_code": rs.error_code, "error": str(rs.error_msg)[:1000]}, self.settings.audit_log_max_bytes)
                if attempt + 1 == attempts:
                    raise ReconnectableFailure(f"BaoStock query failed after {attempts} attempts: {rs.error_code} {rs.error_msg}")
                if rs.error_code in LOGIN_NETWORK_CODES:
                    self._upstream_state = "retrying"
                delay = self.settings.retry_delays[min(attempt, len(self.settings.retry_delays) - 1)] if self.settings.retry_delays else 5
                time.sleep(delay)
            self.last_activity = time.monotonic()
            rows = []
            loop_started = time.monotonic()
            with self._track_upstream(method):
                while rs.next():
                    rows.append(dict(zip(rs.fields, rs.get_row_data())))
                    # 行数和时间上限防止半开连接时 rs.next() 一直返回 True。
                    if len(rows) > self.settings.max_result_rows:
                        raise RuntimeError(
                            f"BaoStock result set exceeded {self.settings.max_result_rows} rows; "
                            "aborting to prevent rs.next() dead-loop"
                        )
                    if time.monotonic() - loop_started > self.settings.watchdog_timeout_seconds:
                        raise ReconnectableFailure(
                            "BaoStock rs.next() stalled (result set read timed out); "
                            "connection likely half-open"
                        )
                    if len(rows) % 100 == 0:
                        self._beat()
            self._upstream_succeeded()
            count = self.storage.usage_today_conservative()
        payload = {"data": rows, "cache_hit": False, "request_count_today": count}
        if use_cache:
            # A-04: 分类型 TTL 写入——空结果单独短期有效；日线按区间远近区分。
            is_empty = not rows
            recent = self._is_recent_quote(method, p)
            self.storage.put_cache(self._key(method, p), rows, method=method,
                                   is_empty=is_empty, recent=recent)
        job = self._active_job
        self.storage.audit({"interface": method, **p, "cache_hit": False, "request_count_today": count,
                            "error_code": "0", "origin": job.origin if job else "maintenance",
                            "request_id": job.request_id if job else "gateway-session", "status": "query_succeeded",
                            "rows_returned": len(rows)},
                           self.settings.audit_log_max_bytes)
        return payload

    def _is_recent_quote(self, method: str, p: dict[str, Any]) -> bool:
        """日线查询是否属于"近期"（区间终点距今 <= 配置窗口），用于 TTL 分类。"""
        if method != "query_history_k_data_plus":
            return False
        end = p.get("end_date", "")
        if not end:
            return False
        try:
            from datetime import datetime as _dt
            end_dt = _dt.strptime(end, "%Y-%m-%d").date()
            today = self.storage.clock.business_date()
            return (today - end_dt).days <= self.settings.cache_recent_quotes_window_days
        except ValueError:
            return False

    def _key(self, method, params):
        return hashlib.sha256(json.dumps({"method": method, "params": params}, sort_keys=True).encode()).hexdigest()
