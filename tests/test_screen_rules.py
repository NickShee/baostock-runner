import tempfile
import unittest
from datetime import date, timedelta
from unittest.mock import patch

from baostock_runner.storage import Storage
from baostock_runner.research import ResearchService
from baostock_runner.backtest import BacktestService
from baostock_runner.weekly import run_weekly
from baostock_runner.rule_screens import catalogue
from baostock_runner.screen_rules import Evaluation, compile_rule, macd_history, TEMPLATES


def spec(formula, rank="CLOSE", **extra):
    return dict(name="样本", formula=formula, rank=rank, **extra)


def evaluate(formula, rows):
    days = sorted(rows)
    ev = Evaluation(days, rows, lambda key, day: None, {})
    root = compile_rule(spec(formula)).condition
    return ev.value(root, len(days)-1), ev.evidence(root, len(days)-1)


class RuleTests(unittest.TestCase):
    def test_formula_validation_and_normalization(self):
        for _, name, formula, rank in TEMPLATES:
            self.assertEqual(compile_rule(spec(formula,rank)).spec["engine"], "patterns_v1", name)
        for formula in ("OPEN", "CLOSE[0] > 2", "MA(0) > 1", "WITHIN(5, CLOSE)", "REF(CLOSE,-1)>1",
                        "CLOSE > 1e999", "DOUBLE_BOTTOM(10,10,50)", "CROSSUP(1, ALL(CLOSE>0))"):
            with self.subTest(formula=formula), self.assertRaises(ValueError):
                compile_rule(spec(formula))
        self.assertEqual(compile_rule(spec("MA(20)>CLOSE")).signature, compile_rule(spec("MA(20) > CLOSE")).signature)

    def test_within_entire_group_and_three_valued_logic(self):
        days = {"01":{"close":12,"volume":1}, "02":{"close":9,"volume":23}, "03":{"close":10,"volume":2}}
        self.assertFalse(evaluate("WITHIN(3, ALL(CLOSE > 11, VOLUME > 15))",days)[0])
        self.assertTrue(evaluate("ALL(WITHIN(3, CLOSE>11), WITHIN(3,VOLUME>15))",days)[0])
        days["01"]["volume"]=20
        ok,trace=evaluate("WITHIN(3, ALL(CLOSE > 11,VOLUME>15))",days)
        self.assertTrue(ok)
        self.assertEqual([e["date"] for e in trace],["01","01"])
        self.assertTrue(evaluate("ANY(CLOSE > 5, ROE > 0)",days)[0])
        self.assertIsNone(evaluate("ALL(CLOSE > 5, ROE > 0)",days)[0])
        self.assertFalse(evaluate("ALL(CLOSE < 5, ROE > 0)",days)[0])

    def test_confirmation_and_price_windows(self):
        lows = [10,10,10,8,10,10,10,10,8.1,10,10]
        rows={f"{i:02d}":{"high":12,"low":low,"close":11} for i,low in enumerate(lows)}
        rows["10"].update(high=14,close=13)
        ok, trace=evaluate("DOUBLE_BOTTOM(10,5,5)",rows)
        self.assertTrue(ok)
        self.assertEqual((trace[0]["第一底"],trace[0]["第二底"],trace[0]["date"]),("03","08","10"))
        self.assertIsNone(evaluate("DOUBLE_BOTTOM(10,5,5)",{k:v for k,v in rows.items() if k<"10"})[0])
        plateau={str(i):dict(high=10.2,low=10,close=10.1,volume=100) for i in range(6)}
        plateau["5"].update(high=12,close=11,volume=160)
        self.assertTrue(evaluate("BASE_BREAK(5,8)",plateau)[0])
        self.assertTrue(evaluate("ALL(CLOSE>PRIOR_HIGH(5), VOLUME>=1.5*PRIOR_VOL(5))",plateau)[0])

    def test_macd_seed_and_warmup(self):
        closes=[(f"{i:03d}",i+1) for i in range(50)]
        all_points,_=macd_history(closes,(12,26,9),"000")
        subset,seed=macd_history(closes,(12,26,9),"040")
        self.assertNotIn("032",all_points)
        self.assertIn("033",all_points)
        self.assertEqual(seed[1],40)
        self.assertEqual(subset["049"],all_points["049"])


class PatternFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        storage=Storage(self.tmp.name+"/db",self.tmp.name+"/log")
        self.r=ResearchService(storage)
        self.b=BacktestService(storage,self.r)
        self.code="sh.600000"
        self.end="2026-09-25"
        d=date(2026,6,1)
        rows=[]
        while d<=date(2026,9,28):
            if d.weekday()<5:
                p=10+len(rows)*.1
                rows.append(dict(date=str(d),open=p-.05,high=p+.1,low=p-.1,close=p,volume=200,turn=2,tradestatus="1",isST="0"))
            d+=timedelta(days=1)
        storage.put_trade_calendar([{"calendar_date":r["date"],"is_trading_day":1} for r in rows])
        storage.put_daily_bars(self.code,"d","1",rows)
        self.template=catalogue(storage)["templates"]

    def test_pure_price_uses_only_prices_and_freezes_definition(self):
        rule=spec("ALL(CLOSE>MA(20), WITHIN(3, CLOSE>OPEN))",max_selected=3)
        with patch.object(self.r, "_finance", side_effect=AssertionError("unrelated dependency")):
            screen=self.r.screen(self.end,codes=[self.code],rule=rule)
            run=run_weekly(self.b,lambda p:None,self.end,"2026-09-28",codes=[self.code],rule=rule)
        saved=self.b.get(run["run_id"])["portfolio"]
        self.assertEqual(saved["weeks"][0]["targets"],screen["results"])
        self.assertEqual(saved["config"]["max_selected"],3)
        self.assertEqual(saved["config"]["rule"],screen["parameters"]["rule"])
        self.r.storage.put_daily_bars(self.code,"d","1",[{"date":"2026-09-28","close":300}])
        self.assertEqual(self.r.screen(self.end,codes=[self.code],rule=rule)["results"],screen["results"])
        catalogue(self.r.storage,rule)
        catalogue(self.r.storage,spec("CLOSE>OPEN",max_selected=1))
        self.assertEqual(len(catalogue(self.r.storage)["saved"]),2)
        self.assertEqual(self.r.get_screen(screen["run_id"])["parameters"]["rule"],saved["config"]["rule"])

    def test_baseline_compatibility_and_missing_inputs(self):
        original=self.r.screen(self.end,codes=[self.code])
        legacy=self.r.screen(self.end,codes=[self.code],rule=self.template[0])
        self.assertEqual(original["results"][0]["status"],legacy["results"][0]["status"])
        self.assertEqual(original["rule_version"],legacy["rule_version"])
        self.assertEqual(legacy["results"][0]["status"],"insufficient_data")
        for dataset,fields in (("profit",{"roeAvg":1}),("cash_flow",{"CFOToNP":1})):
            self.r.storage.put_financials(dataset,self.code,2026,2,dict(fields,pubDate="2026-08-01"))
        original=self.r.screen(self.end,codes=[self.code])
        legacy=self.r.screen(self.end,codes=[self.code],rule=self.template[0])
        self.assertEqual(original["results"][0]["rank"],legacy["results"][0]["rank"])
        self.assertEqual(legacy["results"][0]["status"],"selected")
        for r in self.template:
            with self.subTest(r=r["name"]):
                result=self.r.screen(self.end,codes=[self.code],rule=r)
                self.assertIn("evidence",result["results"][0]["factors"])
