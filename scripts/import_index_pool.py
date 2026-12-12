"""Add validated index snapshots to the existing collection pool.

Run inside the service container so metadata requests share its single worker.
Dry-run is the default; --apply persists additions and wakes the running fetcher.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3

import httpx


# STAR constituents can include 689xxx depositary receipts (e.g. Ninebot).
INDEX_RULES = {"399006": (100, r"sz\.30\d{4}"), "000688": (50, r"sh\.68[89]\d{3}")}


def validate_snapshot(snapshot):
    indices = snapshot["indices"]
    if len(indices) != 2 or {item["index_code"] for item in indices} != set(INDEX_RULES):
        raise ValueError("snapshot must contain exactly 399006 and 000688")
    members = {}
    for item in indices:
        count, pattern = INDEX_RULES[item["index_code"]]
        asof = date.fromisoformat(item["asof_date"])
        if asof > datetime.now(timezone.utc).date():
            raise ValueError("snapshot date is in the future")
        rows = item["constituents"]
        codes = [row["code"] for row in rows]
        if len(codes) != count or len(set(codes)) != count:
            raise ValueError(f"{item['index_code']} must have {count} unique constituents")
        if any(not re.fullmatch(pattern, code) for code in codes):
            raise ValueError(f"invalid board/code in {item['index_code']}")
        if any(not row.get("name") for row in rows):
            raise ValueError("constituent names are required")
        if not item.get("source_url", "").startswith("https://") or not re.fullmatch(
                r"[0-9a-f]{64}", item.get("source_sha256", "")):
            raise ValueError("source URL and SHA-256 are required")
        members.update({row["code"]: row for row in rows})
    return members


def call_tool(url, name, arguments):
    headers = {"Accept": "application/json, text/event-stream"}
    token = os.getenv("BAOSTOCK_HTTP_TOKEN")
    if token:
        headers["Authorization"] = "Bearer " + token
    response = httpx.post(url, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                     "params": {"name": name, "arguments": arguments}},
                          headers=headers, timeout=150, follow_redirects=False)
    response.raise_for_status()
    raw = response.text
    messages = ([json.loads(raw)] if raw.lstrip().startswith("{") else
                [json.loads(line[6:]) for line in raw.splitlines() if line.startswith("data: ")])
    if not messages or "error" in messages[-1]:
        raise RuntimeError(f"MCP request failed: {messages}")
    result = messages[-1]["result"]
    if result.get("isError"):
        raise RuntimeError(f"{name} failed: {result.get('content')}")
    return json.loads("".join(block.get("text", "") for block in result.get("content", [])
                             if block.get("type") == "text"))


def import_snapshot(db, snapshot, basic_rows, *, apply=False):
    members = validate_snapshot(snapshot)
    basic = {row["code"]: row for row in basic_rows}
    missing = sorted(set(members) - set(basic))
    if missing:
        raise ValueError(f"BaoStock master data missing for: {', '.join(missing)}")
    for code in members:
        row = basic[code]
        if row.get("type") != "1" or row.get("status") != "1":
            raise ValueError(f"{code} is not an active stock in BaoStock")
        date.fromisoformat(row["ipoDate"])

    # Lock the write transaction before computing additions, preserving existing
    # securities and their metadata even if an import is repeated.
    if apply:
        db.execute("BEGIN IMMEDIATE")
    try:
        existing = {row[0] for row in db.execute("SELECT code FROM securities")}
        additions = sorted(set(members) - existing)
        report = {"indices": {item["index_code"]: len(item["constituents"])
                              for item in snapshot["indices"]},
                  "asof_dates": {item["index_code"]: item["asof_date"]
                                 for item in snapshot["indices"]},
                  "pool_before": len(existing), "overlap": len(members) - len(additions),
                  "added": len(additions), "pool_after": len(existing) + len(additions),
                  "applied": apply}
        if not apply:
            return report
        now = datetime.now(timezone.utc).isoformat()
        for code in additions:
            row = basic[code]
            values = (code, row.get("code_name") or members[code]["name"], "", row["ipoDate"],
                      row.get("outDate", ""), row["type"], row["status"], "stock", "baostock")
            db.execute("""INSERT INTO securities
                (code,name,trade_status,ipo_date,out_date,type,status,asset_type,source,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)""", (*values, now))
            db.execute("""INSERT INTO security_versions
                (code,observed_at,name,trade_status,ipo_date,out_date,type,status,asset_type,source)
                VALUES (?,?,?,?,?,?,?,?,?,?)""", (code, now, *values[1:]))
        for item in snapshot["indices"]:
            db.executemany("""INSERT INTO index_constituents
                (index_code,asof_date,code,name,fetched_at) VALUES (?,?,?,?,?)
                ON CONFLICT(index_code,asof_date,code) DO UPDATE SET name=excluded.name""",
                [(item["index_code"], item["asof_date"], row["code"], row["name"], now)
                 for row in item["constituents"]])
            detail = json.dumps({"source_url": item["source_url"],
                                 "source_sha256": item["source_sha256"],
                                 "asof_date": item["asof_date"],
                                 "count": len(item["constituents"])}, ensure_ascii=False)
            db.execute("""INSERT INTO dataset_meta(dataset,last_updated,detail) VALUES (?,?,?)
                ON CONFLICT(dataset) DO UPDATE SET last_updated=excluded.last_updated,
                detail=excluded.detail""", ("pool_index:" + item["index_code"], now, detail))
        db.commit()
        return report
    except Exception:
        if apply:
            db.rollback()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--db-path", default=os.getenv("BAOSTOCK_DB_PATH", "/data/baostock.sqlite3"))
    parser.add_argument("--mcp-url", default="http://127.0.0.1:8000/mcp")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    snapshot = json.loads(Path(args.snapshot).read_text())
    validate_snapshot(snapshot)
    status = call_tool(args.mcp_url, "get_backfill_status", {})
    if not status["settings"]["fetch_enabled"]:
        raise RuntimeError("enable BAOSTOCK_FETCH_ENABLED before importing")
    basic = call_tool(args.mcp_url, "get_stock_basic", {"status": "", "fields":
                      "code,code_name,ipoDate,outDate,type,status"})
    # mode=rw refuses to create an empty database at a mistyped path.
    with sqlite3.connect(Path(args.db_path).resolve().as_uri() + "?mode=rw",
                         uri=True, timeout=30) as db:
        report = import_snapshot(db, snapshot, basic["data"], apply=args.apply)
    if args.apply:
        archive = Path(args.db_path).parent / "pool_snapshots"
        archive.mkdir(exist_ok=True)
        filename = "chinext100-star50-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + ".json"
        (archive / filename).write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n")
        report["wake"] = call_tool(args.mcp_url, "start_backfill", {"dataset": "daily_bars"})
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
