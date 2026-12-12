"""Calendar-based portfolio runs on the same frozen screens as individual backtests."""
from collections import Counter
import csv
from datetime import date
from io import StringIO
import math

from .query import valid_code, valid_date
from .screen_rules import compile_rule


def price_limits(contents):
    if not contents:
        return {}
    reader = csv.DictReader(StringIO(contents.lstrip("\ufeff"), newline=""), strict=True)
    if reader.fieldnames != ["date", "code", "up", "down"]:
        raise ValueError("CSV 表头应为 date,code,up,down")
    limits = {}
    try:
        for row in reader:
            day = valid_date(row["date"].strip())
            code = valid_code(row["code"].strip().lower())
            up, down = float(row["up"]), float(row["down"])
            if None in row or not (0 < down < up and math.isfinite(up)):
                raise ValueError("涨跌停价须为正数，涨停价须高于跌停价")
            per_day = limits.setdefault(day, {})
            if code in per_day:
                raise ValueError("日期与证券重复")
            per_day[code] = {"up": up, "down": down}
    except (csv.Error, ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"涨跌停 CSV 第 {reader.line_num} 行有误：{exc}") from exc
    if not limits:
        raise ValueError("涨跌停 CSV 缺少数据行")
    return limits


def run_weekly(backtest, progress, start_date, end_date, codes=None, max_selected=None,
               mode="revised_history", initial_cash=1_000_000, fee_bps=10, slippage_bps=5,
               boundaries_csv="", boundary_source="", rule=None, preflight=False):
    if max_selected is None:
        max_selected = rule.get("max_selected", 10) if isinstance(rule, dict) else 10
    if rule is not None:
        rule = compile_rule(rule).spec
        rule["max_selected"] = max_selected
    if valid_date(start_date) >= valid_date(end_date):
        raise ValueError("结束日期必须晚于开始日期")
    if not (0 < initial_cash <= 1e12 and 0 <= fee_bps <= 100 and 0 <= slippage_bps <= 100):
        raise ValueError("请检查初始资金、费率和滑点")
    if type(max_selected) is not int or not 1 <= max_selected <= 10:
        raise ValueError("持股数须为 1 至 10 的整数")
    if mode not in {"point_in_time", "revised_history"}:
        raise ValueError("未知的研究口径")
    if codes is not None and (not isinstance(codes, list) or not 1 <= len(codes) <= 5000):
        raise ValueError("固定股票池应含 1 至 5000 个证券代码")
    if boundaries_csv and not boundary_source.strip():
        raise ValueError("请注明涨跌停价文件来源")
    limits = price_limits(boundaries_csv)
    with backtest.storage._session() as db:
        first, last = db.execute("SELECT MIN(calendar_date),MAX(calendar_date) FROM trade_calendar").fetchone()
        if not first or start_date < first or end_date > last:
            raise ValueError("本地交易日历未覆盖所选区间")
        days = [r[0] for r in db.execute(
            "SELECT calendar_date FROM trade_calendar WHERE calendar_date BETWEEN ? AND ? "
            "AND is_trading_day=1 ORDER BY calendar_date", (start_date, end_date))]
    # A transition between consecutive trading sessions proves the previous close
    # ended its exchange week and that its next opening is inside the experiment.
    schedule = [(day, following) for day, following in zip(days, days[1:])
                if date.fromisoformat(day).isocalendar()[:2] != date.fromisoformat(following).isocalendar()[:2]]
    if not 1 <= len(schedule) <= 520:
        raise ValueError("区间须包含 1 至 520 个周末收盘信号及其下一交易日")
    weeks = []
    for index, (signal, execution) in enumerate(schedule, 1):
        progress({"phase": "screen", "week": index, "total": len(schedule), "date": signal})
        try:
            screen = backtest.research.screen(signal, codes=codes, mode=mode, max_selected=max_selected, rule=rule, compact=True)
        except ValueError as exc:
            raise ValueError(f"{signal} 选股失败：{exc}") from exc
        rows = screen["results"]
        weeks.append({
            "screen_id": screen["run_id"], "signal_date": signal, "execution_date": execution,
            "quality": screen["quality"], "rule_version": screen["rule_version"], "evaluated": len(rows),
            "targets": [r for r in rows if r["status"] == "selected"],
            "reasons": dict(Counter(reason for r in rows for reason in r["reasons"])),
            "screen_gaps": [{"code": r["code"], "reasons": r["reasons"]} for r in rows if r["status"] == "insufficient_data"],
        })
    progress({"phase": "nav", "total": len(weeks)})
    config = dict(start_date=start_date, end_date=end_date, codes=codes, mode=mode, max_selected=max_selected,
                  initial_cash=initial_cash, fee_bps=fee_bps, slippage_bps=slippage_bps, boundary_source=boundary_source)
    if rule:
        config["rule"] = rule
    result = backtest.simulate([week["screen_id"] for week in weeks], end_date, initial_cash, fee_bps,
                               slippage_bps, 3, limits, None, portfolio={"config": config, "weeks": weeks}, preflight=preflight)
    if preflight:
        return result
    return {"run_id": result["run_id"]}
