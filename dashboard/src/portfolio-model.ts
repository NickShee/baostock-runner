import type { RuleSpec, Evidence } from './screen-rules'
export type Config = {
  rule?: RuleSpec
  start_date: string; end_date: string; codes: string[] | null; max_selected: number
  initial_cash: number; fee_bps: number; slippage_bps: number; mode: string; boundary_source: string
}
export type Holding = { code: string; quantity: number; value: number | null }
export type Issue = { code: string; reason: string; signal_date?: string; side?: string }
export type Day = { date: string; nav: number; drawdown: number; cash: number; holdings: Holding[]; reasons: Issue[] }
export type Week = {
  signal_date: string; execution_date: string; evaluated: number; rule_version: string
  targets: { code: string; rank: number; factors: { momentum_20?: number; score?:number; evidence?:Evidence[] } }[]
  reasons: Record<string, number>; screen_gaps: {code: string; reasons: string[]}[]
}
export type Fill = { signal_date: string; date: string; code: string; side: string; quantity: number; price: number; gross: number; fee: number }
export type Order = { signal_date: string; date?: string; code: string; status: string }
export type Result = {
  run_id: string; portfolio: { config: Config; weeks: Week[] }; daily: Day[]; fills: Fill[]; orders: Order[]
  metrics: { initial_cash: number; ending_nav: number; cumulative_return: number | null; max_drawdown: number | null; fees: number }
  quality: string; quality_reasons: string[]; signal_quality: string
}
const numbers = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 })
const percentages = new Intl.NumberFormat('zh-CN', { style: 'percent', maximumFractionDigits: 2 })
export const number = (value: number | null | undefined) =>
  value == null ? '—' : numbers.format(Math.abs(value) < .005 ? 0 : value)
export const percent = (value: number | null | undefined) => value == null ? '—' : percentages.format(value)
const reasons: Record<string, string> = {
  signal_bar_missing:'缺少信号日行情', condition_data_missing:'条件计算数据不足', rank_data_missing:'排序指标缺数据', rule_not_matched:'规则未命中',
  price_limit_unknown: '缺少涨跌停价', suspended_or_open_missing: '停牌或缺少开盘价',
  price_limit_blocked: '开盘触及涨跌停', valuation_missing_over_3_days: '估值缺失超过 3 天',
  insufficient_price_window: '历史收盘价不足', insufficient_turn_window: '历史换手率不足',
  baseline_v1_threshold: '动量、净资产收益率或经营现金流条件未通过', rank_limit: '排名超出持股数',
  not_tradable_on_signal_day: '信号日无法交易', st: 'ST 股票', profit_unavailable: '缺少可用利润表',
  cash_flow_unavailable: '缺少可用现金流量表', roeAvg_missing: '缺少净资产收益率', CFOToNP_missing: '缺少经营现金流指标',
  valuation_or_order_incomplete: '估值或订单执行不完整', screen_data_missing: '选股输入数据不完整',
  user_supplied_price_boundaries_unverified: '导入的涨跌停价未经独立验证',
  revised_history: '修订历史', survivorship_bias: '固定池可能含幸存者偏差', point_in_time: '历史时点数据',
  expired: '挂单到期', pending_at_end: '区间结束仍待成交', superseded: '被新一周的目标替换',
  filled: '已成交', satisfied: '已达目标仓位', pending: '待执行',
}
export const explain = (key: string) => reasons[key] || key
export const sideName = (side?: string) => side === 'buy' ? '买入' : side === 'sell' ? '卖出' : '—'
export const csvTemplate = 'data:text/csv;charset=utf-8,' + encodeURIComponent('\uFEFFdate,code,up,down\r\n')
export function drawdownWindow(daily: Day[]) {
  let high = 0, peak = 0, trough = 0
  for (let i = 1; i < daily.length; i++) {
    if (daily[i].nav >= daily[high].nav) high = i
    if (daily[i].drawdown < daily[trough].drawdown) { peak = high; trough = i }
  }
  return { peak, trough }
}
export function weekOn(weeks: Week[], date: string) {
  let current: Week | undefined
  for (const week of weeks) {
    if (week.execution_date > date) break
    current = week
  }
  return current
}
