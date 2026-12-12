"""Versioned, bounded screening expressions. The interpreter reads market data only."""
import ast
from dataclasses import dataclass
import hashlib
import json
import math
import operator
import statistics

ENGINE = "patterns_v1"
BASE_FORMULA = "ALL(MOM(20) > 0, ROE > 0, CFO_NP > 0)"
TEMPLATES = [
    ("baseline_v1", "动量与质量", BASE_FORMULA, "MOM(20)"),
    ("trend", "均线多头排列", "ALL(CLOSE > MA(20), MA(20) > MA(60), MA(20) > REF(MA(20), 5))", "MOM(20)"),
    ("breakout", "放量突破", "ALL(CLOSE > PRIOR_HIGH(20), VOLUME >= 1.5 * PRIOR_VOL(20))", "VOLUME / PRIOR_VOL(20)"),
    ("pullback", "上升趋势回踩", "ALL(MA(20) > MA(60), ABS(LOW / MA(20) - 1) <= 0.02, CLOSE > MA(20))", "MOM(20)"),
    ("macd", "MACD 金叉", "CROSSUP(DIF(12,26,9), DEA(12,26,9))", "DIF(12,26,9) - DEA(12,26,9)"),
    ("shadow", "长下影反弹", "ALL(CLOSE > OPEN, HIGH > LOW, OPEN - LOW >= 2 * (CLOSE - OPEN), OPEN - LOW >= 0.5 * (HIGH - LOW))", "(OPEN - LOW) / (HIGH - LOW)"),
    ("double_bottom", "双底突破颈线", "DOUBLE_BOTTOM(60, 5, 5)", "MOM(20)"),
    ("base_break", "平台整理后突破", "BASE_BREAK(15, 8)", "CLOSE / PRIOR_HIGH(15)"),
]
FIELDS = {"OPEN": "open", "HIGH": "high", "LOW": "low", "CLOSE": "close", "VOLUME": "volume", "TURN": "turn"}
FINANCE = {"ROE": ("profit", "roeAvg"), "CFO_NP": ("cash_flow", "CFOToNP")}
CMP = {ast.Gt: (">", operator.gt), ast.GtE: (">=", operator.ge), ast.Lt: ("<", operator.lt),
       ast.LtE: ("<=", operator.le), ast.Eq: ("==", operator.eq), ast.NotEq: ("!=", operator.ne)}
ARITH = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv}
WINDOWS = {"MA", "MOM", "VOLATILITY", "AVG_TURN", "PRIOR_HIGH", "PRIOR_LOW", "PRIOR_VOL"}
PATTERNS = {"DOUBLE_BOTTOM", "BASE_BREAK"}


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


def integer(node, lo, hi):
    if not isinstance(node, ast.Constant) or type(node.value) is not int or not lo <= node.value <= hi:
        raise ValueError(f"周期或参数须为 {lo} 至 {hi} 的整数")
    return node.value


def parse(text, expected):
    if not isinstance(text, str) or not 1 <= len(text.strip()) <= 2400:
        raise ValueError("公式长度须在 1 至 2400 个字符之间")
    try:
        node = ast.parse(text.strip(), mode="eval").body
    except (SyntaxError, RecursionError) as exc:
        raise ValueError("公式语法有误，请检查括号和运算符") from exc
    if sum(1 for _ in ast.walk(node)) > 180:
        raise ValueError("公式条件过多")

    def check(n, kind, depth=0):
        if depth > 14:
            raise ValueError("公式嵌套过深")
        def arg(x, k):
            return check(x, k, depth + 1)
        if kind == "number":
            if isinstance(n, ast.Constant) and type(n.value) in (int, float) and finite(n.value) is not None:
                return 1
            if isinstance(n, ast.Name) and n.id in FIELDS.keys() | FINANCE.keys():
                return 1
            if isinstance(n, ast.BinOp) and type(n.op) in ARITH:
                return max(arg(n.left, kind), arg(n.right, kind))
            if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
                return arg(n.operand, kind)
        elif isinstance(n, ast.Compare) and len(n.ops) == 1 and type(n.ops[0]) in CMP:
            return max(arg(n.left, "number"), arg(n.comparators[0], "number"))
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and not n.keywords:
            name, args = n.func.id, n.args
            if kind == "bool":
                if name in ("ALL", "ANY") and 1 <= len(args) <= 20:
                    return max(arg(a, kind) for a in args)
                if name == "WITHIN" and len(args) == 2:
                    return integer(args[0], 1, 60) - 1 + arg(args[1], kind)
                if name in ("CROSSUP", "CROSSDOWN") and len(args) == 2:
                    return 1 + max(arg(a, "number") for a in args)
                if name == "BASE_BREAK" and len(args) == 2:
                    integer(args[1], 1, 100)
                    return 1 + integer(args[0], 3, 250)
                if name == "DOUBLE_BOTTOM" and len(args) == 3:
                    window = integer(args[0], 10, 250)
                    integer(args[1], 1, 50)
                    integer(args[2], 3, window - 5)
                    return 1 + window
            else:
                if name in WINDOWS and len(args) == 1:
                    return integer(args[0], 2, 250) + int(name in {"MOM", "VOLATILITY", "PRIOR_HIGH", "PRIOR_LOW", "PRIOR_VOL"})
                if name in ("DIF", "DEA") and len(args) == 3:
                    fast, slow, sig = [integer(a, 1, 120) for a in args]
                    if fast >= slow:
                        raise ValueError("MACD 快线周期须小于慢线周期")
                    return slow + sig - 1
                if name == "REF" and len(args) == 2:
                    return integer(args[1], 1, 250) + arg(args[0], kind)
                if name == "ABS" and len(args) == 1:
                    return arg(args[0], kind)
        raise ValueError("不支持的条件、指标或参数：" + ast.unparse(n)[:100])

    window = check(node, expected)
    if window > 750:
        raise ValueError("公式所需窗口超过 750 个交易日")
    return node, window


def visual(n):
    if isinstance(n, ast.Compare):
        return {"type": "compare", "left": ast.unparse(n.left), "op": CMP[type(n.ops[0])][0], "right": ast.unparse(n.comparators[0])}
    name, args = n.func.id, n.args
    if name in ("ALL", "ANY"):
        return {"type": name.lower(), "children": [visual(a) for a in args]}
    if name == "WITHIN":
        return {"type": "within", "days": args[0].value, "child": visual(args[1])}
    if name in ("CROSSUP", "CROSSDOWN"):
        return {"type": "compare", "left": ast.unparse(args[0]), "op": name, "right": ast.unparse(args[1])}
    return {"type": "pattern", "name": name, "params": [a.value for a in args]}


@dataclass
class Rule:
    spec: dict
    condition: ast.AST
    ranking: ast.AST
    window: int
    signature: str
    macd: set

    @property
    def baseline(self):
        return (self.spec["formula"], self.spec["rank"], self.spec["direction"]) == (BASE_FORMULA, "MOM(20)", "desc")


def compile_rule(raw):
    if not isinstance(raw, dict):
        raise ValueError("请选择有效的筛选规则")
    name = raw.get("name", "自定义规则")
    direction = raw.get("direction", "desc")
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 64 or direction not in ("asc", "desc"):
        raise ValueError("请输入 1 至 64 字的规则名并选择排序方向")
    if raw.get("engine", ENGINE) != ENGINE:
        raise ValueError("暂不支持此规则版本")
    cond, cw = parse(raw.get("formula"), "bool")
    rank, rw = parse(raw.get("rank"), "number")
    spec = dict(engine=ENGINE, formula=ast.unparse(cond), rank=ast.unparse(rank), direction=direction)
    cap = raw.get("max_selected", 10)
    if type(cap) is not int or not 1 <= cap <= 10:
        raise ValueError("持股数须为 1 至 10 的整数")
    spec["max_selected"] = cap
    sig = hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()
    macd = {tuple(a.value for a in n.args) for tree in (cond, rank) for n in ast.walk(tree)
            if isinstance(n, ast.Call) and n.func.id in ("DIF", "DEA")}
    return Rule({**spec, "name": name.strip()}, cond, rank, max(cw, rw), sig, macd)


def describe(rule):
    return {**rule.spec, "tree": visual(rule.condition), "signature": rule.signature}


def macd_history(closes, periods, first_day):
    fast, slow, signal = periods
    f = s = dea = 0.
    count, seed, points = 0, None, {}
    for day, close in closes:
        close = finite(close)
        if close is None or close <= 0:
            continue
        if count == 0:
            f = s = close
        else:
            f += (close-f)*2/(fast+1)
            s += (close-s)*2/(slow+1)
        dif = f-s
        dea += (dif-dea)*2/(signal+1)
        count += 1
        if day < first_day:
            seed = [day, count, f, s, dea]
        elif count >= slow+signal-1:
            points[day] = (dif, dea)
    return points, seed


class Evaluation:
    def __init__(self, days, bars, finance, macd):
        self.days = days
        self.bars = bars
        self.finance = finance
        self.macd = macd
        self.cache = {}
        self.events = {}
        self.pattern_data = {}

    def field(self, key, i):
        if i < 0:
            return None
        day = self.days[i]
        if key in FINANCE:
            return self.finance(key, day)
        bar = self.bars.get(day, {})
        if str(bar.get("tradestatus")) == "0":
            return None
        return finite(bar.get(FIELDS[key]))

    def series(self, key, end, size):
        if end < size - 1:
            return None
        values = [self.field(key, j) for j in range(end-size+1, end+1)]
        return None if None in values else values

    def value(self, n, i):
        if i < 0:
            return None
        key = (n, i)
        if key not in self.cache:
            self.cache[key] = self._value(n, i)
        return self.cache[key]

    def _value(self, n, i):
        val = self.value
        if isinstance(n, ast.Constant):
            return n.value
        if isinstance(n, ast.Name):
            return self.field(n.id, i)
        if isinstance(n, ast.UnaryOp):
            v = val(n.operand, i)
            return -v if v is not None and isinstance(n.op, ast.USub) else v
        if isinstance(n, ast.BinOp):
            a, b = val(n.left, i), val(n.right, i)
            if a is None or b is None or isinstance(n.op, ast.Div) and b == 0:
                return None
            return finite(ARITH[type(n.op)](a, b))
        if isinstance(n, ast.Compare):
            a, b = val(n.left, i), val(n.comparators[0], i)
            return None if a is None or b is None else CMP[type(n.ops[0])][1](a, b)
        name, args = n.func.id, n.args
        if name in ("ALL", "ANY"):
            values = [val(a, i) for a in args]
            decisive = name == "ANY"
            if decisive in values:
                return decisive
            return None if None in values else not decisive
        if name == "WITHIN":
            unknown = False
            for j in range(i, i-args[0].value, -1):
                v = val(args[1], j)
                if v is True:
                    self.events[n, i] = j
                    return True
                unknown |= v is None
            return None if unknown else False
        if name in ("CROSSUP", "CROSSDOWN"):
            a, b = args
            prev, ref, today, threshold = val(a, i-1), val(b, i-1), val(a, i), val(b, i)
            if None in (prev, ref, today, threshold):
                return None
            return prev <= ref and today > threshold if name == "CROSSUP" else prev >= ref and today < threshold
        if name == "REF":
            return val(args[0], i-args[1].value)
        if name == "ABS":
            v = val(args[0], i)
            return None if v is None else abs(v)
        if name in ("DIF", "DEA"):
            data = self.macd[tuple(a.value for a in args)].get(self.days[i])
            return data[name == "DEA"] if data else None
        size = args[0].value
        if name in PATTERNS:
            return self.pattern(n, i, name, size)
        key = {"PRIOR_HIGH": "HIGH", "PRIOR_LOW": "LOW", "PRIOR_VOL": "VOLUME", "AVG_TURN": "TURN"}.get(name, "CLOSE")
        values = self.series(key, i-int(name.startswith("PRIOR_")), size + int(name in ("MOM", "VOLATILITY")))
        if values is None:
            return None
        if name in ("MA", "AVG_TURN", "PRIOR_VOL"):
            return statistics.mean(values)
        if name == "PRIOR_HIGH":
            return max(values)
        if name == "PRIOR_LOW":
            return min(values)
        if min(values) <= 0:
            return None
        if name == "MOM":
            return (values[-1]/values[0]-1)*100
        return statistics.stdev(b/a-1 for a, b in zip(values, values[1:])) * math.sqrt(252)*100

    def pattern(self, n, i, name, size):
        lows, highs = self.series("LOW", i-1, size), self.series("HIGH", i-1, size)
        close = self.field("CLOSE", i)
        if lows is None or highs is None or close is None or min(lows) <= 0:
            return None
        start = i-size
        tolerance = n.args[1].value
        if name == "BASE_BREAK":
            width = (max(highs)/min(lows)-1)*100
            self.pattern_data[n, i] = {"平台起日": self.days[start], "平台末日": self.days[i-1],
                                       "平台上沿": max(highs), "振幅(%)": width, "确认收盘": close}
            return width <= tolerance and close > max(highs)
        previous = self.field("CLOSE", i-1)
        if previous is None:
            return None
        today_low = self.field("LOW", i)
        if today_low is None:
            return None
        pivot_lows = lows + [today_low]
        pivots = [j for j in range(2, len(pivot_lows)-2) if all(pivot_lows[j] < pivot_lows[k] for k in (j-2,j-1,j+1,j+2))]
        distance = n.args[2].value
        for end_index in range(len(pivots)-1, 0, -1):
            second = pivots[end_index]
            for first in reversed(pivots[:end_index]):
                if second-first < distance or (max(lows[first],lows[second])/min(lows[first],lows[second])-1)*100 > tolerance:
                    continue
                neck = max(highs[first+1:second])
                if previous <= neck < close:
                    # Once a confirmed pair has broken out, a later recross is not its first confirmation.
                    earlier = self.series("CLOSE", i-1, size-second-1)
                    if earlier is None:
                        return None
                    if max(earlier) > neck:
                        continue
                    self.pattern_data[n, i] = {"第一底": self.days[start+first], "第二底": self.days[start+second],
                                               "第一底价": lows[first], "第二底价": lows[second], "颈线": neck, "确认收盘": close}
                    return True
        return False

    def evidence(self, n, i):
        value = self.value(n, i)
        base = {"date": self.days[i], "expression": ast.unparse(n), "matched": value}
        if isinstance(n, ast.Compare):
            return [{**base, "left": self.value(n.left, i), "right": self.value(n.comparators[0], i)}]
        name = n.func.id
        if name in ("ALL", "ANY"):
            return [item for a in n.args for item in self.evidence(a, i)]
        if name == "WITHIN" and value is True:
            return self.evidence(n.args[1], self.events[n, i])
        if name in ("CROSSUP", "CROSSDOWN"):
            a, b = n.args
            return [{**base, "left": self.value(a,i), "right": self.value(b,i),
                     "previous_left": self.value(a,i-1), "previous_right": self.value(b,i-1)}]
        return [{**base, **self.pattern_data.get((n,i), {})}]
