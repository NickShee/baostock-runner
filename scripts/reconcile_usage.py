"""One-time repair of daily rollover. Run with the writer stopped and a verified backup."""
import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")


def reconcile(db, audit, day, apply=False):
    """Only remove carry when every recorded increment is independently accounted for."""
    yesterday = (day - timedelta(days=1)).isoformat()
    today = day.isoformat()
    tables = ("usage", "download_usage")
    db.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
    try:
        def counters(key):
            return tuple((db.execute(f"SELECT request_count FROM {table} WHERE usage_date=?",
                                     (key,)).fetchone() or (0,))[0] for table in tables)

        old, previous = counters(today), counters(yesterday)
        attempts = []
        covered = False
        for path in [audit, *sorted(audit.parent.glob(audit.name + ".20*"), reverse=True)]:
            with path.open() as stream:
                for line in stream:
                    event = json.loads(line)
                    stamp = datetime.fromisoformat(event["timestamp"]).astimezone(SHANGHAI)
                    if stamp.date() < day:
                        covered = True
                    if stamp.date() == day and event.get("status") == "attempt":
                        attempts.append((event["request_count_today"], event["background_request_count_today"],
                                         event["origin"] == "fetcher"))
            if covered:
                break
        counts = (len(attempts), sum(r[2] for r in attempts))
        if counts == old:
            return {"day": today, "unchanged": old}
        if not covered or not attempts:
            raise RuntimeError("incomplete audit coverage")
        carry = tuple(a - b for a, b in zip(old, counts))
        if any(x not in (0, prev) for x, prev in zip(carry, previous)):
            raise RuntimeError("ledger discrepancy differs from previous day")
        total, background = carry
        for counter, downloaded, is_fetch in sorted(attempts):
            total += 1
            background += is_fetch
            if (counter, downloaded) != (total, background):
                raise RuntimeError("non-contiguous attempt log")
        report = {"day": today, "original": old, "corrected": counts, "carry": carry}
        if apply:
            for table, count in zip(tables, counts):
                db.execute(f"UPDATE {table} SET request_count=? WHERE usage_date=?", (count, today))
            db.execute("INSERT INTO dataset_meta(dataset,last_updated,detail) VALUES (?,?,?)",
                       ("usage_reconciliation:" + today, datetime.now(SHANGHAI).isoformat(), json.dumps(report)))
            db.commit()
        return report
    finally:
        db.rollback()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="/data/baostock.sqlite3")
    parser.add_argument("--audit", type=Path, default=Path("/data/baostock-audit.jsonl"))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    mode = "rw" if args.apply else "ro"
    with sqlite3.connect(Path(args.db).resolve().as_uri() + "?mode=" + mode, uri=True) as conn:
        print(json.dumps(reconcile(conn, args.audit, datetime.now(SHANGHAI).date(), args.apply)))
