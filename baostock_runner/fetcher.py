"""后台分批次下载器（P1）。

设计约束（BaoStock 官方：非线程安全，并行需用多进程）：
- fetcher 不直连 BaoStock，所有请求都通过 gateway 的唯一 worker 队列执行
  （gateway.call / gateway.daily_bars），天然串行，与 MCP 请求共享同一条连接。
- 预算隔离：fetcher 独立使用 download_usage 计数，硬顶 =
  daily_hard_limit * fetch_budget_ratio（默认 2/3 = 0.67）。达到即软暂停
  （不抛错、不抢占），次日按天计数自动恢复。MCP 至少保留 1/3 额度。
- 断点续传：download_jobs 表记录每个 (dataset, batch_id) 的状态；
  已 done 的批次重启后自动跳过。
- 幂等：所有事实表使用复合主键 + INSERT OR REPLACE，可重复执行。
- 日线按交易日历及上市区间核对实际缺口；优先全池近期行情，空结果延迟重试。
"""

import datetime
import json
import threading
import time
from itertools import islice
from typing import Any

from .config import Settings
from .gateway import BaoStockGateway
from .storage import DailyGap, _merge_date_windows
from .timeutil import Clock, parse_check_time


def _num(value: Any) -> float | None:
    """把上游字符串数值转为 float；空串/非法返回 None（与 daily_bars REAL 列一致）。"""
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


class BudgetExhausted(Exception):
    """fetcher 当日下载预算已用完（软暂停信号，次日自动恢复）。"""


FINANCIAL_METHODS = {
    "profit": "query_profit_data",
    "growth": "query_growth_data",
    "balance": "query_balance_data",
    "cash_flow": "query_cash_flow_data",
    "operation": "query_operation_data",
    "dupont": "query_dupont_data",
}

# 日线回填字段（与 MCP get_stock_daily_bars 默认字段一致，多带估值/ST 字段）
DAILY_FIELDS = (
    "date,code,open,high,low,close,preclose,volume,amount,adjustflag,"
    "turn,tradestatus,pctChg,peTTM,pbMRQ,psTTM,pcfNcfTTM,isST"
)

HISTORY_TRADE_DAYS = 63
HISTORY_CODE_LIMIT = 25
HISTORY_REQUEST_LIMIT = 8
HISTORY_SLICE_INTERVAL = datetime.timedelta(minutes=1)
HISTORY_RESCAN_INTERVAL = datetime.timedelta(days=1)


class Fetcher:
    def __init__(self, gateway: BaoStockGateway, settings: Settings | None = None):
        self.gateway = gateway
        self.settings = settings or gateway.settings
        self.storage = gateway.storage
        # A-01: 统一时间。业务日/预算按 Asia/Shanghai；审计时间 UTC。
        self.clock: Clock = gateway.clock
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()
        self._history_due_at: datetime.datetime | None = None
        self._state_lock = threading.Lock()
        self._state: dict[str, Any] = {
            "running": False,
            "current": "not started",
            "dataset": "",
            "done": 0,
            "total": 0,
            "last_error": "",
            "updated_at": "",
        }
        self.thread = threading.Thread(target=self._run, name="baostock-fetcher", daemon=True)

    # ---------- A-01: 业务日/时间辅助 ----------

    @property
    def business_today(self) -> str:
        """当前上海业务日（YYYY-MM-DD）。"""
        return self.clock.business_date().isoformat()

    # ---------- lifecycle ----------

    def start(self):
        if not self.settings.fetch_enabled:
            return
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.wake_event.set()

    def wake(self, dataset: str = ""):
        """立即唤醒一次调度循环（供 start_backfill MCP 工具使用）。"""
        if dataset and dataset != "auto":
            self._requested_dataset = dataset
            self._set_state(dataset=dataset)
        self.wake_event.set()

    @property
    def state(self) -> dict[str, Any]:
        with self._state_lock:
            return dict(self._state)

    def _set_state(self, **kw):
        kw.setdefault("updated_at", self.clock.now_utc().isoformat())
        with self._state_lock:
            self._state.update(kw)

    # ---------- budget ----------

    @property
    def fetch_budget(self) -> int:
        return max(0, min(self.settings.daily_hard_limit,
                          int(self.settings.daily_hard_limit * self.settings.fetch_budget_ratio)))

    def budget_left(self) -> int:
        return max(0, self.fetch_budget - self.storage.download_usage_today_conservative())

    # ---------- main loop ----------

    def _sleep(self, seconds: float):
        self.wake_event.wait(timeout=seconds)
        self.wake_event.clear()

    def _run(self):
        self._set_state(current="fetcher started")
        # A-03: 重启回收——进程重启后回收过期 running 任务，避免任务永久卡死。
        try:
            recovered = self.storage.job_recover_stale_running()
            if recovered:
                self._set_state(current=f"recovered {recovered} stale running job(s)")
        except Exception as exc:
            self._set_state(last_error=f"startup recovery failed: {exc}")
        while not self.stop_event.is_set():
            if self.settings.offline:
                self._set_state(running=False, current="offline mode; fetcher idle")
                self._sleep(60)
                continue
            try:
                if self.budget_left() <= 0:
                    self._set_state(running=False, current="download budget exhausted; paused until next day")
                    self._sleep(self.settings.fetch_pause_sleep_seconds)
                    continue
                self._set_state(running=True)
                did_work = self._step_once()
                if did_work:
                    continue
                self._set_state(running=False, current="waiting for next fetch poll")
                idle_seconds = self.settings.fetch_idle_sleep_seconds
                if self._history_due_at is not None:
                    until_history = (self._history_due_at - self.clock.now_utc()).total_seconds()
                    idle_seconds = min(idle_seconds, max(0.0, until_history))
                self._sleep(idle_seconds)
            except BudgetExhausted:
                self._set_state(running=False, current="download budget exhausted; paused until next day")
                self._sleep(self.settings.fetch_pause_sleep_seconds)
            except Exception as exc:
                self._set_state(running=False, current=f"error: {exc}", last_error=str(exc))
                self._sleep(60)

    def _step_once(self) -> bool:
        """执行一个批次的工作；返回是否发生了真实的 BaoStock 请求。

        初始化类任务（证券池/日历/行业/成分）必须短路完成；
        轮询类任务（日线/财务/分红/复权）逐个尝试，任何一个做了活就返回 True，
        避免因某类任务暂时无活而短路掉后续阶段（如日线完成后必须继续财务）。
        """
        requested = getattr(self, "_requested_dataset", None)
        if requested:
            self._requested_dataset = None
            methods = {
                "securities": self._fetch_universe_init,
                "calendar": self._fetch_calendar,
                "industry": self._fetch_industry,
                "index_constituents": self._fetch_index,
                "daily_bars": lambda: self._fetch_daily_batch(force_history=True),
                "financials": self._fetch_financial_batch,
                "dividends": self._fetch_dividends_batch,
                "adjust_factors": self._fetch_adjust_factors_batch,
            }
            return methods[requested]()
        if self._need_universe_init():
            return self._fetch_universe_init()
        if self._need_calendar():
            return self._fetch_calendar()
        if self._need_industry():
            return self._fetch_industry()
        if self._fetch_index():
            return True
        meta = self.storage.get_meta("securities")
        if self.settings.fetch_universe == "hs300" and (not meta or f"asof={self.business_today}" not in (meta["detail"] or "")):
            return self._fetch_universe_init()
        # C-02: daily_batch 模式优先做每日主采集；无活后回落到逐股缺口/历史路径。
        if self.settings.fetch_mode == "daily_batch":
            if self._fetch_daily_batch_mode():
                return True
        if self._fetch_daily_batch():
            return True
        if self._fetch_financial_batch():
            return True
        if self.settings.fetch_include_dividends and self._fetch_dividends_batch():
            return True
        if self.settings.fetch_include_adjust_factors and self._fetch_adjust_factors_batch():
            return True
        return False

    # ---------- init: securities pool + base data ----------

    def _need_universe_init(self) -> bool:
        return self.storage.count_securities() == 0

    def _fetch_universe_init(self) -> bool:
        if self.settings.fetch_universe != "hs300":
            self._set_state(last_error=f"universe '{self.settings.fetch_universe}' not supported in P1")
            return False
        self._set_state(current="init: fetching hs300 constituents")
        today = self.business_today
        codes = self.storage.get_index_codes("hs300", today) or self._download_index_codes("hs300", today)
        basic_res = self._bounded_call("query_stock_basic", {"code": "", "code_name": ""})
        basic_by_code = {r["code"]: r for r in basic_res["data"] if r.get("code")}
        if not codes or not basic_by_code:
            raise RuntimeError("empty securities master or HS300 snapshot")
        existing = {r["code"]: r for r in self.storage.get_securities()}
        rows = []
        # Keep explicitly imported securities and former constituents for research.
        for code in sorted(set(codes) | existing.keys()):
            b = basic_by_code.get(code)
            old = existing.get(code, {})
            if not b and old:
                continue
            b = b or {}
            row = dict(old, code=code)
            for key, upstream in (("name", "code_name"), ("ipo_date", "ipoDate"),
                                  ("out_date", "outDate"), ("type", "type"), ("status", "status")):
                row[key] = b.get(upstream) or old.get(key) or ""
            if row["out_date"] and row["out_date"] <= today:
                row["status"] = "0"
            if row != old:
                rows.append(row)
        self.storage.put_securities(rows)
        self.storage.retire_obsolete_jobs(today)
        total = self.storage.count_securities()
        self.storage.set_meta("securities", detail=f"hs300 count={len(set(codes))} pool={total} changed={len(rows)} asof={today}")
        self._set_state(current=f"securities={total}, changed={len(rows)}", done=total, total=total)
        return True

    def _need_calendar(self) -> bool:
        """A-01: 按覆盖终点触发补齐。

        目标终点 = 上海业务日 + 可配置预拉窗口（默认 0 = 不假设未来）。
        本地日历最大日期 < 目标终点即触发补齐；不依赖 meta 月份判断。
        """
        max_date = self.storage.calendar_max_date()
        if max_date is None:
            return True
        target = self._calendar_target_end()
        return max_date < target

    def _calendar_target_end(self) -> str:
        """日历补齐目标终点：上海业务日 + prelook 窗口。"""
        end = datetime.date.fromisoformat(self.business_today)
        if self.settings.calendar_prelook_days > 0:
            end += datetime.timedelta(days=self.settings.calendar_prelook_days)
        return end.isoformat()

    def _fetch_calendar(self) -> bool:
        start = self.settings.fetch_daily_start_date
        end = self._calendar_target_end()
        self._set_state(current="init: fetching trade calendar")
        res = self._bounded_call("query_trade_dates", {"start_date": start, "end_date": end})
        rows = [
            {"calendar_date": r["calendar_date"], "is_trading_day": int(r["is_trading_day"])}
            for r in res["data"] if r.get("calendar_date")
        ]
        self.storage.put_trade_calendar(rows)
        self.storage.set_meta("trade_calendar", detail=f"rows={len(rows)} range={start}..{end}")
        self._set_state(current=f"trade calendar refreshed: {len(rows)} days")
        return True

    def _need_industry(self) -> bool:
        meta = self.storage.get_meta("stock_industry")
        if meta is None:
            return True
        last = meta.get("last_updated", "")
        try:
            d = datetime.date.fromisoformat(last[:10])
            return (datetime.date.fromisoformat(self.business_today) - d).days >= 7
        except ValueError:
            return True

    def _fetch_industry(self) -> bool:
        self._set_state(current="init: fetching industry classification")
        res = self._bounded_call("query_stock_industry", {"code": ""})
        codes = set(self.storage.get_securities_codes())
        rows = [
            {
                "code": r["code"],
                "industry": r.get("industry", ""),
                "classification": r.get("industryClassification", ""),
                "update_date": r.get("updateDate", ""),
            }
            for r in res["data"] if r.get("code") in codes
        ]
        self.storage.put_stock_industry(rows)
        self.storage.set_meta("stock_industry", detail=f"rows={len(rows)}")
        self._set_state(current=f"industry refreshed: {len(rows)} rows")
        return True

    def _download_index_codes(self, index: str, day: str) -> list[str]:
        method = f"query_{index}_stocks"
        result = self._bounded_call(method, {})
        rows = [{"code": r["code"], "name": r.get("code_name", "")}
                for r in result["data"] if r.get("code")]
        if not rows:
            raise RuntimeError(f"{method} returned no constituents")
        self.storage.put_index_constituents(index, day, rows)
        return [r["code"] for r in rows]

    def _fetch_index(self) -> bool:
        today = self.business_today
        missing = self.storage.missing_index_snapshots(("hs300", "sz50", "zz500"), today)
        if not missing:
            return False
        self._set_state(current="refreshing index constituents")
        for index in missing:
            # Re-evaluate the outstanding indices if the batch crosses Shanghai midnight.
            if self.business_today != today:
                return True
            self._download_index_codes(index, today)
        self.storage.set_meta("index_constituents", detail=f"asof={today}")
        self._set_state(current=f"index constituents refreshed asof={today}")
        return True

    # ---------- daily bars backfill (分批) ----------

    def _latest_trade_date(self) -> str:
        """A-01: 目标交易日。

        - 当日检查默认从上海时间 daily_check_time（默认 18:00）开始，仅代表"开始尝试"。
        - 盘前/盘中（早于检查时间）以最近已结束交易日为目标，不把今天当作已完成。
        - 空结果不代表当天完成（由覆盖检查/任务状态在 A-02/A-03 负责）。
        """
        now_sh = self.clock.now_shanghai()
        today = now_sh.date()
        check = parse_check_time(self.settings.daily_check_time)
        if now_sh.time() >= check and self.storage.is_trading_day(today.isoformat()):
            # 已过检查时间且今天是交易日：目标 = 今天（开始尝试）
            return today.isoformat()
        # 否则以最近已结束交易日为目标：严格早于今天（今天尚未结束/不是交易日）
        yesterday = (today - datetime.timedelta(days=1)).isoformat()
        return self.storage.latest_trade_date(yesterday) or yesterday

    def _need_daily_backfill(self) -> bool:
        return self.storage.count_securities() > 0

    def _adjustflags(self) -> list[str]:
        return list(dict.fromkeys(flag.strip() for flag in self.settings.fetch_adjustflags.split(",")
                                  if flag.strip())) or ["3", "2"]

    # ---------- C-02: daily_batch 主采集（按日批量接口） ----------

    def _fetch_daily_batch_mode(self) -> bool:
        """按日批量接口做每日主采集（最近 N 个交易日窗口）。

        设计（C-02）：
        - 仅当 fetch_mode == 'daily_batch' 且本地已有交易日历时启用。
        - 批量响应先校验再提交：截断（行数低于阈值）、重复键冲突或未解释缺失
          不得标记整日完成。
        - 缺估值字段（peTTM/pbMRQ/psTTM/pcfNcfTTM）时追加补充任务，不把行情
          覆盖报告当作筛选就绪报告。
        - 批量接口不可用（未白名单/权限/超时）时降级逐股路径，保留降级状态。
        - 未通过真实实验（EXT-02）前，本模式仅用于隔离验证，生产默认仍 per_stock。
        """
        if self.settings.fetch_mode != "daily_batch":
            return False
        latest = self._latest_trade_date()
        if not latest:
            return False
        # 主采集窗口：最近 N 个交易日（从本地日历取）。
        calendar = self._trade_dates_in_range("1990-01-01", latest)
        if not calendar:
            return False
        window = calendar[-self.settings.daily_batch_window_days:]
        pending_days = []
        for day in window:
            # 日期级任务：当天已 succeeded 且行数达标则跳过。
            if self.storage.job_status("daily_bars_day", day) == self.storage.JOB_SUCCEEDED:
                continue
            pending_days.append(day)
        if not pending_days:
            return False
        self._set_state(current=f"daily_batch mode: {len(pending_days)} days",
                        dataset="daily_bars_day", total=len(pending_days), done=0)
        done = 0
        for day in pending_days:
            if self.budget_left() <= 0:
                raise BudgetExhausted()
            try:
                result = self.gateway.call(
                    "query_daily_history_k_AStock", {"date": day},
                    use_cache=False, priority=1, origin="fetcher")
            except Exception as exc:
                # 批量接口不可用 → 降级逐股，保留降级状态。
                self._set_state(current=f"daily_batch fallback per_stock ({type(exc).__name__})")
                return self._fallback_per_stock_day(day, latest)
            rows = result.get("data", [])
            # 校验：截断/未解释缺失不得标记整日完成。
            if len(rows) < self.settings.daily_batch_min_rows:
                self.storage.job_upsert("daily_bars_day", day,
                                        self.storage.JOB_RETRYABLE_FAILED,
                                        error=f"truncated/insufficient rows: {len(rows)}")
                self._set_state(done=done)
                return True
            # 标准化并校验重复键。
            std_rows, duplicates = self._standardize_batch_rows(day, rows)
            if duplicates:
                self.storage.job_upsert("daily_bars_day", day,
                                        self.storage.JOB_RETRYABLE_FAILED,
                                        error=f"duplicate keys: {len(duplicates)}")
                self._set_state(done=done)
                return True
            if not std_rows:
                self.storage.job_upsert("daily_bars_day", day,
                                        self.storage.JOB_RETRYABLE_FAILED,
                                        error="no valid rows after standardization")
                self._set_state(done=done)
                return True
            # 提交（幂等：INSERT OR REPLACE）。
            written = self._commit_batch_daily(day, std_rows, adjustflag="3")
            # 缺估值字段 → 追加补充任务（不阻塞行情覆盖完成）。
            missing_valuation = self._missing_valuation_fields(rows)
            if missing_valuation:
                self.storage.job_upsert("daily_bars_day", day, self.storage.JOB_SUCCEEDED,
                                        rows_written=written,
                                        error=f"missing valuation fields: {','.join(sorted(missing_valuation))}")
            else:
                self.storage.job_upsert("daily_bars_day", day, self.storage.JOB_SUCCEEDED,
                                        rows_written=written)
            done += 1
            self._set_state(done=done)
        self._set_state(current=f"daily_batch mode done: {done} days")
        return True

    def _standardize_batch_rows(self, day: str, rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[str]]:
        """批量行标准化（对齐逐股 DAILY_FIELDS 列）并检查重复 (code) 键。"""
        seen: set[str] = set()
        duplicates: list[str] = []
        std: list[dict[str, Any]] = []
        for r in rows:
            code = (r.get("code") or "").strip()
            if not code:
                continue
            if code in seen:
                duplicates.append(code)
                continue
            seen.add(code)
            row_date = r.get("date") or day
            std.append({
                "date": row_date, "code": code,
                "open": r.get("open", ""), "high": r.get("high", ""),
                "low": r.get("low", ""), "close": r.get("close", ""),
                "preclose": r.get("preclose", ""), "volume": r.get("volume", ""),
                "amount": r.get("amount", ""), "adjustflag": r.get("adjustflag", "3"),
                "turn": r.get("turn", ""), "tradestatus": r.get("tradestatus", ""),
                "pctChg": r.get("pctChg", ""), "peTTM": r.get("peTTM", ""),
                "pbMRQ": r.get("pbMRQ", ""), "psTTM": r.get("psTTM", ""),
                "pcfNcfTTM": r.get("pcfNcfTTM", ""), "isST": r.get("isST", ""),
            })
        return std, duplicates

    @staticmethod
    def _missing_valuation_fields(rows: list[dict[str, Any]]) -> set[str]:
        """检测批量响应缺失的估值字段（不把行情覆盖当筛选就绪）。"""
        required = {"peTTM", "pbMRQ", "psTTM", "pcfNcfTTM"}
        missing: set[str] = set()
        for r in rows[:50]:
            for field in required:
                value = r.get(field, "")
                if value is None or value == "":
                    missing.add(field)
        return missing

    def _commit_batch_daily(self, day: str, rows: list[dict[str, Any]],
                            adjustflag: str = "3") -> int:
        """批量行提交到 daily_bars 事实表（幂等）。返回写入行数。

        字段对齐 storage.daily_bars 表（v1 基础列 + A-02 追加 preclose/tradestatus/
        isST/peTTM/pbMRQ/psTTM/pcfNcfTTM；full 列存入 raw_json）。
        """
        now = self.clock.now_utc().isoformat()
        values = []
        for r in rows:
            code = r["code"]
            full = json.dumps({k: r.get(k, "") for k in (
                "open", "high", "low", "close", "preclose", "volume", "amount",
                "adjustflag", "turn", "tradestatus", "pctChg", "peTTM", "pbMRQ",
                "psTTM", "pcfNcfTTM", "isST")}, ensure_ascii=False)
            values.append((
                code, r["date"], "d", adjustflag,
                _num(r.get("open", "")), _num(r.get("high", "")),
                _num(r.get("low", "")), _num(r.get("close", "")),
                _num(r.get("volume", "")), _num(r.get("amount", "")),
                _num(r.get("pctChg", "")), _num(r.get("turn", "")),
                full, now,
                _num(r.get("preclose", "")), r.get("tradestatus", ""),
                r.get("isST", ""), _num(r.get("peTTM", "")),
                _num(r.get("pbMRQ", "")), _num(r.get("psTTM", "")),
                _num(r.get("pcfNcfTTM", "")),
            ))
        if not values:
            return 0
        with self.storage._session() as db:
            db.executemany("""INSERT OR REPLACE INTO daily_bars
                (code, bar_date, frequency, adjustflag,
                 open, high, low, close, volume, amount, pct_chg, turn,
                 raw_json, updated_at,
                 preclose, tradestatus, isST, peTTM, pbMRQ, psTTM, pcfNcfTTM)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                values)
        return len(values)

    def _fallback_per_stock_day(self, day: str, latest: str) -> bool:
        """批量接口不可用时：降级逐股路径补当天缺口，保留降级状态。"""
        pending = self.storage.get_daily_pending_codes(
            limit=self.settings.fetch_batch_size, end_date=day,
            primary_adjustflag=self.settings.fetch_adjustflags.split(",")[0].strip() or "3")
        if not pending:
            # 无缺口即当天已覆盖；标 succeeded（降级完成）。
            self.storage.job_upsert("daily_bars_day", day, self.storage.JOB_SUCCEEDED,
                                    rows_written=0)
            return True
        done = 0
        for code in pending:
            if self.budget_left() <= 0:
                raise BudgetExhausted()
            for af in self._adjustflags():
                self.gateway.daily_bars({
                    "code": code, "fields": DAILY_FIELDS,
                    "start_date": day, "end_date": day,
                    "frequency": "d", "adjustflag": af,
                }, use_cache=False, priority=1, origin="fetcher")
                self.storage.job_upsert("daily_bars", f"{code}|{af}", self.storage.JOB_SUCCEEDED)
            done += 1
            self._set_state(done=done)
        self.storage.job_upsert("daily_bars_day", day, self.storage.JOB_SUCCEEDED,
                                rows_written=done)
        return True

    def _fetch_daily_batch(self, *, force_history: bool = False) -> bool:
        latest = self._latest_trade_date()
        adjustflags = self._adjustflags()
        start = self.settings.fetch_daily_start_date
        trade_dates = self._trade_dates_in_range(
            start, latest, limit=max(1, self.settings.daily_batch_window_days), newest_first=True)
        if not trade_dates:
            self._history_due_at = None
            return False

        recent_start = trade_dates[-1]
        gaps = self.storage.get_daily_gaps(recent_start, latest, adjustflags)
        did_work, _ = self._repair_daily_gaps(gaps, recent_start, latest, recent=True)
        if did_work:
            return True
        return self._fetch_daily_history(recent_start, adjustflags, force=force_history)

    def _fetch_daily_history(self, recent_start: str, adjustflags: list[str], *, force: bool) -> bool:
        history_start = self.settings.fetch_daily_start_date
        if recent_start <= history_start:
            self._history_due_at = None
            return False
        history_end = (datetime.date.fromisoformat(recent_start) - datetime.timedelta(days=1)).isoformat()
        now = self.clock.now_utc()
        scope = [history_start, self.settings.daily_batch_window_days, sorted(set(adjustflags))]
        meta = self.storage.get_meta("daily_bars_history_scan")
        cursor = json.loads(meta["detail"]) if meta and meta["detail"] else {}
        if cursor.get("scope") != scope:
            cursor = {"scope": scope}

        due_at = cursor.get("due_at")
        if not force and due_at and due_at > now.isoformat():
            self._history_due_at = datetime.datetime.fromisoformat(due_at)
            return False
        scan_start = cursor.get("start", history_start)
        scan_end = cursor.get("end")
        if scan_end is None:
            dates = self._trade_dates_in_range(scan_start, history_end, limit=HISTORY_TRADE_DAYS)
            if not dates:
                self._save_daily_history_cursor({"scope": scope}, HISTORY_RESCAN_INTERVAL)
                return False
            scan_end = dates[-1]
        scan_end = min(scan_end, history_end)

        cpu_started, wall_started = time.thread_time(), time.perf_counter()
        code_limit = min(HISTORY_CODE_LIMIT, max(1, self.settings.fetch_batch_size))
        page = self.storage.get_securities_codes(after=cursor.get("after_code", ""), limit=code_limit + 1)
        codes = page[:code_limit]
        gaps = self.storage.get_daily_gaps(scan_start, scan_end, adjustflags, codes=codes)
        self.storage.audit({
            "interface": "daily_history_scan", "origin": "fetcher", "status": "scanned",
            "start_date": scan_start, "end_date": scan_end, "codes_checked": len(codes),
            "missing_dates": sum(len(dates) for dates in gaps.values()),
            "cpu_ms": round((time.thread_time() - cpu_started) * 1000, 3),
            "wall_ms": round((time.perf_counter() - wall_started) * 1000, 3),
        }, self.settings.audit_log_max_bytes)

        # Save the current slice before any network requests so restarts retain its boundaries.
        cursor.update(start=scan_start, end=scan_end)
        self._save_daily_history_cursor(cursor, HISTORY_SLICE_INTERVAL)
        did_work, scanned = self._repair_daily_gaps(
            gaps, scan_start, scan_end, recent=False, request_limit=HISTORY_REQUEST_LIMIT)
        if scanned:
            if len(page) > code_limit:
                cursor["after_code"] = codes[-1]
            else:
                cursor = {"scope": scope,
                          "start": (datetime.date.fromisoformat(scan_end) + datetime.timedelta(days=1)).isoformat()}
        self._save_daily_history_cursor(cursor, HISTORY_SLICE_INTERVAL)
        return did_work

    def _save_daily_history_cursor(self, cursor: dict, interval: datetime.timedelta) -> None:
        self._history_due_at = self.clock.now_utc() + interval
        self.storage.set_meta("daily_bars_history_scan", json.dumps({
            **cursor, "due_at": self._history_due_at.isoformat(),
        }))

    def _repair_daily_gaps(self, gaps: dict[tuple[str, str], dict[str, DailyGap]],
                           scope_start: str, scope_end: str, *, recent: bool,
                           request_limit: int | None = None) -> tuple[bool, bool]:
        now = self.clock.now_utc().isoformat()
        due = {key: [day for day, gap in dates.items() if not gap.next_retry_at or gap.next_retry_at <= now]
               for key, dates in gaps.items()}
        pending = list(dict.fromkeys(code for (code, _), days in due.items() if days))
        if recent and self.settings.fetch_batch_size >= 0:
            pending = pending[:self.settings.fetch_batch_size]
        if not pending:
            return False, True

        scope = "recent" if recent else "history"
        self._set_state(current=f"daily {scope} backfill: {len(pending)} codes", dataset="daily_bars",
                        total=len(pending), done=0)
        request_count = 0
        adjustflags = self._adjustflags()
        for code in pending:
            for af in adjustflags:
                days = due.get((code, af))
                if not days:
                    continue
                remaining = gaps[(code, af)]
                attempted_window = False
                try:
                    # One forward-adjusted request refreshes the stored span together.
                    windows = ([{"start": min(days), "end": max(days), "days": len(days)}]
                               if af == "2" else _merge_date_windows(days))
                    sorted_days = iter(sorted(days))
                    for win in windows:
                        if request_limit is not None and request_count >= request_limit:
                            return True, False
                        if self.budget_left() <= 0:
                            raise BudgetExhausted()
                        attempted = {day: remaining[day] for day in islice(sorted_days, win["days"])}
                        request_count += 1
                        attempted_window = True
                        self._fetch_daily_window(code, af, win["start"], win["end"],
                                                 attempted, remaining, recent=recent)
                finally:
                    if recent and attempted_window:
                        next_retry = min((gap.next_retry_at or "" for gap in remaining.values()), default="")
                        self.storage.job_upsert(
                            "daily_bars", f"{code}|{af}",
                            self.storage.JOB_WAITING_DATA if remaining else self.storage.JOB_SUCCEEDED,
                            window_start=scope_start, window_end=scope_end, next_retry_at=next_retry or None)
            self._set_state(done=self.state["done"] + 1)
        return request_count > 0, True

    def _fetch_daily_window(self, code: str, adjustflag: str, start_date: str, end_date: str,
                            attempted: dict[str, DailyGap], remaining: dict[str, DailyGap], *, recent: bool) -> None:
        error = None
        try:
            self.gateway.daily_bars({
                "code": code, "fields": DAILY_FIELDS,
                "start_date": start_date, "end_date": end_date,
                "frequency": "d", "adjustflag": adjustflag,
            }, use_cache=False, force_refresh=True, priority=1, origin="fetcher")
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"[:1000]
            raise
        finally:
            cpu_started, wall_started = time.thread_time(), time.perf_counter()
            missing = self.storage.get_daily_gaps(start_date, end_date, [adjustflag], codes=[code]).get(
                (code, adjustflag), {})
            unresolved = {day: missing[day] for day in attempted if day in missing}
            base_seconds = max(60 if recent else 900, self.settings.fetch_idle_sleep_seconds)
            backoff = self.storage.record_daily_gap_attempt(
                code, adjustflag, attempted, unresolved, base_seconds,
                max(base_seconds, 3600 if recent else 86400), error=error)
            for day in attempted:
                del remaining[day]
            remaining.update(backoff)
            self.storage.audit({
                "interface": "daily_bars_backfill", "origin": "fetcher", "status": "verified",
                "code": code, "adjustflag": adjustflag, "start_date": start_date, "end_date": end_date,
                "days_filled": len(attempted) - len(backoff), "remaining_dates": list(backoff),
                "next_retry_at": min((gap.next_retry_at for gap in backoff.values()), default=None),
                "error": error,
                "cpu_ms": round((time.thread_time() - cpu_started) * 1000, 3),
                "wall_ms": round((time.perf_counter() - wall_started) * 1000, 3),
            }, self.settings.audit_log_max_bytes)

    def _trade_dates_in_range(self, start_date: str, end_date: str, *,
                              limit: int = -1, newest_first: bool = False) -> list[str]:
        """读取本地交易日历在 [start, end] 内的交易日列表（用于覆盖检查）。"""
        order = "DESC" if newest_first else "ASC"
        with self.storage._session() as db:
            rows = db.execute(
                "SELECT calendar_date FROM trade_calendar "
                f"WHERE is_trading_day=1 AND calendar_date BETWEEN ? AND ? ORDER BY calendar_date {order} LIMIT ?",
                (start_date, end_date, limit)).fetchall()
        return [r[0] for r in rows]

    # ---------- financials backfill (A-03: 状态机 + 修订检查 + 退避) ----------

    def _need_financial_backfill(self) -> bool:
        return self.storage.count_securities() > 0

    def _current_ended_quarter(self) -> tuple[int, int]:
        """当前已结束季度：上海业务日所在季度往前推（季度结束后才视为已结束）。

        例：10月（Q4 进行中）→ 已结束季度为 Q3；1月 → 上一年 Q4。
        """
        now = self.clock.business_date()
        quarter = (now.month - 1) // 3 + 1
        if quarter == 1:
            return now.year - 1, 4
        return now.year, quarter - 1

    def _is_future_quarter(self, year: int, quarter: int) -> bool:
        """未来未结束季度不入队。"""
        ended = self._current_ended_quarter()
        return (year, quarter) > ended

    def _retry_delay(self, attempts: int) -> str:
        """指数退避：60s 起、翻倍、最长 1h；返回 UTC ISO 时间（可注入时钟）。"""
        delay = min(self.settings.task_retry_base_seconds * (2 ** max(0, attempts - 1)),
                    self.settings.task_retry_max_seconds)
        return self.storage.clock.now_utc().timestamp() + delay

    def _iso_from_ts(self, ts: float) -> str:
        return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).isoformat()

    def _financial_job_due(self, ds: str, code: str, year: int, quarter: int) -> tuple[bool, str]:
        """判断财务任务是否到期执行；返回 (是否执行, 原因)。

        - succeeded：按修订检查周期（近两季度每天/其余 30 天）判断是否到期重查。
        - waiting_data：next_retry_at 到期（空财报 24h 后重查）。
        - retryable_failed 按 next_retry_at 重试，pending 或无记录立即执行。
        - permanent_failed：不再执行（需人工处置）。
        """
        job_id = f"{code}|{year}Q{quarter}|{ds}"
        status = self.storage.job_status("financials", job_id)
        now_iso = self.storage.clock.now_utc().isoformat()
        if status == self.storage.JOB_PERMANENT_FAILED:
            return False, "permanent_failed"
        if status == self.storage.JOB_SUCCEEDED:
            fetched = self.storage.financial_fetched_at(ds, code, year, quarter)
            if not fetched:
                return True, "succeeded but no fact row (recheck)"
            ended_year, ended_q = self._current_ended_quarter()
            recent = 0 <= (ended_year - year) * 4 + ended_q - quarter < 2
            # 近两个已结束季度每天检查，其余 30 天检查
            days = self.settings.financial_revision_check_days if recent else \
                self.settings.financial_revision_check_days_full
            from datetime import datetime as _dt
            fetched_dt = _dt.fromisoformat(fetched)
            threshold = self.storage.clock.now_utc().timestamp() - days * 86400
            if fetched_dt.timestamp() < threshold:
                return True, f"revision check due (>{days}d)"
            return False, "revision check not due"
        if status in {self.storage.JOB_WAITING_DATA, self.storage.JOB_RETRYABLE_FAILED}:
            row = self.storage._job_row("financials", job_id)
            if row and row["next_retry_at"] and row["next_retry_at"] > now_iso:
                return False, f"{status} not due"
            return True, f"{status} retry due"
        return True, f"status={status or 'none'}"

    def _fetch_financial_batch(self) -> bool:
        codes = self.storage.get_securities_codes()
        if not codes:
            return False
        datasets = [x.strip() for x in self.settings.fetch_financial_datasets.split(",") if x.strip()] or ["profit"]
        current_year = self.clock.business_date().year
        listed = {row["code"]: row["ipo_date"] for row in self.storage.get_securities()
                  if len(row.get("ipo_date") or "") == 10}
        # Give new members with no financial jobs a first pass before periodic revisions.
        with self.storage._session() as db:
            known = {row[0] for row in db.execute(
                "SELECT DISTINCT substr(batch_id,1,9) FROM download_jobs WHERE dataset='financials'")}
        for code in sorted(codes, key=known.__contains__):
            if self.budget_left() <= 0:
                raise BudgetExhausted()
            for year in range(current_year, self.settings.fetch_financial_start_year - 1, -1):
                if listed.get(code) and str(year) < listed[code][:4]:
                    continue
                for quarter in (4, 3, 2, 1):
                    if self._is_future_quarter(year, quarter):
                        continue  # 未来未结束季度不入队
                    for ds in datasets:
                        if ds not in FINANCIAL_METHODS:
                            continue
                        due, reason = self._financial_job_due(ds, code, year, quarter)
                        if not due:
                            continue
                        job_id = f"{code}|{year}Q{quarter}|{ds}"
                        self._set_state(current=f"financials: {code} {year}Q{quarter} {ds} ({reason})",
                                        dataset="financials", done=1, total=1)
                        try:
                            res = self._bounded_call(
                                FINANCIAL_METHODS[ds],
                                {"code": code, "year": year, "quarter": quarter})
                            # 同事务提交：财务数据 + 任务成功状态（成功数据与作业完成状态同事务）。
                            with self.storage._session() as db:
                                if res["data"]:
                                    for row in res["data"]:
                                        self.storage._put_financials_in_txn(
                                            db, ds, code, year, quarter, row,
                                            fetched_at=self.storage.clock.now_utc().isoformat())
                                    self.storage._job_upsert_in_txn(
                                        db, "financials", job_id, self.storage.JOB_SUCCEEDED,
                                        rows_written=len(res["data"]))
                                else:
                                    # 空财报：不写事实行，标记 waiting_data 等待披露窗口重查。
                                    self.storage._job_upsert_in_txn(
                                        db, "financials", job_id, self.storage.JOB_WAITING_DATA,
                                        next_retry_at=self._iso_from_ts(
                                            self.storage.clock.now_utc().timestamp()
                                            + self.settings.financial_waiting_retry_hours * 3600),
                                        error="empty report period (waiting for release)")
                            return True
                        except BudgetExhausted:
                            raise
                        except Exception as exc:
                            # 网络失败指数退避；失败股票不阻塞后续任务（捕获后继续）。
                            attempts = self.storage.job_attempts("financials", job_id) + 1
                            self.storage.job_upsert(
                                "financials", job_id, self.storage.JOB_RETRYABLE_FAILED,
                                error=str(exc), error_class=type(exc).__name__,
                                next_retry_at=self._iso_from_ts(self._retry_delay(attempts)))
                            self._set_state(last_error=f"financials {job_id}: {exc}")
        return False

    # ---------- dividends / adjust factors (A-03: 检查窗口增量更新) ----------

    def _need_dividends(self) -> bool:
        return True

    def _fetch_dividends_batch(self) -> bool:
        """分红按检查窗口增量更新：不再按股票永久完成。

        succeeded 且未到检查窗口 → 跳过；否则重新查询并刷新事实行。
        """
        codes = self.storage.get_securities_codes()
        for code in codes:
            if self.budget_left() <= 0:
                raise BudgetExhausted()
            job_id = f"{code}|all"
            status = self.storage.job_status("dividends", job_id)
            if status == self.storage.JOB_SUCCEEDED:
                # 检查窗口：succeeded 后 30 天内不重复（分红低频，按窗口刷新）
                row = self.storage._job_row("dividends", job_id)
                if row and row["updated_at"]:
                    from datetime import datetime as _dt
                    try:
                        fetched_dt = _dt.fromisoformat(row["updated_at"])
                        if self.storage.clock.now_utc().timestamp() - fetched_dt.timestamp() < 30 * 86400:
                            continue
                    except ValueError:
                        pass
            self._set_state(current=f"dividends: {code}", dataset="dividends")
            try:
                res = self._bounded_call("query_dividend_data", {"code": code, "year": 0})
                self.storage.put_dividend(code, 0, "all", res["data"])
                self.storage.job_upsert("dividends", job_id, self.storage.JOB_SUCCEEDED,
                                        rows_written=len(res["data"]))
            except BudgetExhausted:
                raise
            except Exception as exc:
                attempts = self.storage.job_attempts("dividends", job_id) + 1
                self.storage.job_upsert("dividends", job_id, self.storage.JOB_RETRYABLE_FAILED,
                                        error=str(exc), error_class=type(exc).__name__,
                                        next_retry_at=self._iso_from_ts(self._retry_delay(attempts)))
            return True
        return False

    def _fetch_adjust_factors_batch(self) -> bool:
        """复权因子按检查窗口增量更新：不再按股票永久完成。"""
        codes = self.storage.get_securities_codes()
        for code in codes:
            if self.budget_left() <= 0:
                raise BudgetExhausted()
            status = self.storage.job_status("adjust_factors", code)
            if status == self.storage.JOB_SUCCEEDED:
                row = self.storage._job_row("adjust_factors", code)
                if row and row["updated_at"]:
                    from datetime import datetime as _dt
                    try:
                        fetched_dt = _dt.fromisoformat(row["updated_at"])
                        if self.storage.clock.now_utc().timestamp() - fetched_dt.timestamp() < 7 * 86400:
                            continue
                    except ValueError:
                        pass
            self._set_state(current=f"adjust_factors: {code}", dataset="adjust_factors")
            try:
                res = self._bounded_call("query_adjust_factor", {
                    "code": code,
                    "start_date": self.settings.fetch_daily_start_date,
                    "end_date": self.business_today,
                })
                # D-02: 直接传原始行（含 dividOperateDate）给 storage，
                # 由 FactorAdapter 映射为统一 effective_date；不再依赖错误的 'date' 假设。
                rows = res["data"]
                self.storage.put_adjust_factors(code, rows)
                self.storage.job_upsert("adjust_factors", code, self.storage.JOB_SUCCEEDED,
                                        rows_written=len(rows))
            except BudgetExhausted:
                raise
            except Exception as exc:
                attempts = self.storage.job_attempts("adjust_factors", code) + 1
                self.storage.job_upsert("adjust_factors", code, self.storage.JOB_RETRYABLE_FAILED,
                                        error=str(exc), error_class=type(exc).__name__,
                                        next_retry_at=self._iso_from_ts(self._retry_delay(attempts)))
            return True
        return False

    # ---------- helper ----------

    def _bounded_call(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """带预算闸门的 gateway 调用：强制绕过参数缓存并计入 download_usage。

        priority=1：fetcher 请求为低优先级，MCP 查询（priority=0）可插队。
        """
        if self.budget_left() <= 0:
            raise BudgetExhausted()
        return self.gateway.call(method, params, use_cache=False, priority=1, origin="fetcher")
