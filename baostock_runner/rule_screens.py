"""Screen rule catalogue, immutable saved definitions and stock-level evaluation."""
import hashlib
import json
from .chip_distribution import HISTORY_START
from .screen_rules import FINANCE, TEMPLATES, Evaluation, compile_rule, describe, finite, macd_history


def catalogue(storage, save=None):
    with storage._session() as db:
        db.execute("CREATE TABLE IF NOT EXISTS saved_screen_rules (id TEXT PRIMARY KEY, definition TEXT NOT NULL, saved_at TEXT NOT NULL)")
        if save is not None:
            rule = compile_rule(save)
            raw = json.dumps(rule.spec, sort_keys=True, ensure_ascii=False)
            key = hashlib.sha256(raw.encode()).hexdigest()
            db.execute("INSERT OR IGNORE INTO saved_screen_rules VALUES (?,?,?)", (key, raw, storage.clock.now_utc().isoformat()))
        saved = db.execute("SELECT id,definition,saved_at FROM saved_screen_rules ORDER BY saved_at DESC,id").fetchall()
    builtins = []
    for key, name, formula, rank in TEMPLATES:
        entry = compile_rule(dict(name=name, formula=formula, rank=rank))
        builtins.append(dict(id=key, **describe(entry)))
    return {"templates": builtins, "saved": [dict(id=k, saved_at=t, **describe(compile_rule(json.loads(s)))) for k,s,t in saved]}


def evaluate_pool(research, codes, asof, mode, rule):
    storage = research.storage
    results, snapshots = [], {}
    with storage._session() as db:
        days = [r[0] for r in db.execute(
            "SELECT calendar_date FROM trade_calendar WHERE is_trading_day=1 AND calendar_date<=? "
            "ORDER BY calendar_date DESC LIMIT ?", (asof, rule.window))][::-1]
        for code in codes:
            def load(start):
                if mode == "point_in_time":
                    return storage.get_daily_bars_asof(code, "d", "1", start, asof, asof)
                return storage.get_daily_bars(code, "d", "1", start, asof)
            bars = load(days[0])
            by_day = {r["date"]: r for r in bars}
            financial, macd, seeds = {}, {}, {}
            snapshot = {"bars": bars, "finance": financial, "ema_seeds": seeds}
            snapshots[code] = snapshot
            def finance(key, day):
                stamp = key + "@" + day
                if stamp not in financial:
                    dataset, field = FINANCE[key]
                    financial[stamp] = research._finance(db, code, dataset, field, day, mode)[0]
                record = financial[stamp]
                return finite(record["data"].get(FINANCE[key][1])) if record else None
            latest = by_day.get(asof)
            if not latest or str(latest.get("tradestatus")) not in ("0", "1"):
                results.append(dict(code=code, status="insufficient_data", factors={}, reasons=["signal_bar_missing"], rank=None))
                continue
            if str(latest["tradestatus"]) == "0" or str(latest.get("isST","")).lower() in ("1","true"):
                reason = "not_tradable_on_signal_day" if str(latest["tradestatus"]) == "0" else "st"
                results.append(dict(code=code, status="excluded", factors={}, reasons=[reason], rank=None))
                continue
            if rule.macd:
                if mode == "point_in_time":
                    closes = [(b["date"],b.get("close")) for b in load(HISTORY_START) if str(b.get("tradestatus")) != "0"]
                else:
                    closes = storage.backward_close_history(code, HISTORY_START, asof)
                for periods in rule.macd:
                    macd[periods], seed = macd_history(closes, periods, days[0])
                    seeds[",".join(map(str,periods))] = seed
            ev = Evaluation(days, by_day, finance, macd)
            i = len(days)-1
            match = ev.value(rule.condition, i)
            score = ev.value(rule.ranking, i) if match is True else None
            evidence = ev.evidence(rule.condition, i)
            factors = {"evidence": evidence, "score": score, "condition_matched": match, "signal_date": asof,
                       "trigger_dates": sorted({e["date"] for e in evidence if e["matched"] is True})}
            if match is False:
                status, reasons = "not_matched", ["rule_not_matched"]
            elif match is None or score is None:
                status, reasons = "insufficient_data", ["condition_data_missing" if match is None else "rank_data_missing"]
            else:
                status, reasons = "eligible", []
            results.append(dict(code=code, status=status, reasons=reasons, factors=factors, rank=None))
    return results, snapshots


def legacy_evidence(row, date):
    f = row["factors"]
    evidence = []
    for field, label, unit in (("momentum_20","MOM(20)",100),("roeAvg","ROE",1),("CFOToNP","CFO_NP",1)):
        value = f.get(field)
        evidence.append({"date": date, "expression": label+" > 0", "left": None if value is None else value*unit,
                         "right": 0, "matched": None if value is None else value>0})
    f.update(evidence=evidence, score=evidence[0]["left"], trigger_dates=[date] if row["status"]=="eligible" else [])
