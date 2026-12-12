import { human, showEvidence } from './screen-rules'
import { useMemo, useState } from 'preact/hooks'
import { PortfolioChart } from './PortfolioChart'
import { drawdownWindow, explain, number, percent, sideName, weekOn, type Day, type Result, type Week } from './portfolio-model'

function Rows({ columns, rows, empty }: { columns: string[]; rows: string[][]; empty: string }) {
  const [limit, setLimit] = useState(60)
  if (!rows.length) return <p className="portfolio-empty">{empty}</p>
  return <div className="table-wrap"><table><thead><tr>{columns.map(c => <th key={c}>{c}</th>)}</tr></thead>
    <tbody>{rows.slice(0, limit).map((row, i) => <tr key={i}>{row.map((v, j) => <td key={j}>{v}</td>)}</tr>)}</tbody></table>
    {rows.length > limit && <button type="button" onClick={() => setLimit(limit + 60)}>显示更多（共 {rows.length} 条）</button>}</div>
}

function WeekDetail({ week, day, result }: { week: Week; day: Day; result: Result }) {
  const fills = result.fills.filter(f => f.signal_date === week.signal_date && f.date <= day.date)
  const orders = result.orders.filter(o => o.signal_date === week.signal_date && (!o.date || o.date <= day.date))
  const events = result.daily.filter(d => d.date >= week.execution_date && d.date <= day.date)
    .flatMap(d => d.reasons.filter(r => r.signal_date === week.signal_date).map(r => [d.date, r.code, explain(r.reason)]))
  const codes = new Set([...week.targets.map(t => t.code), ...day.holdings.map(h => h.code), ...orders.map(o => o.code)])
  const rows = [...codes].map(code => {
    const target = week.targets.find(t => t.code === code)
    const holding = day.holdings.find(h => h.code === code)
    const trades = fills.filter(f => f.code === code)
    const lastOrder = orders.filter(o => o.code === code).pop()
    const lastEvent = events.filter(e => e[1] === code).pop()
    const status = lastOrder?.status
    const progress = trades.map(t => t.date + ' ' + sideName(t.side)).join('、')
    return [code, target ? '第 ' + target.rank + ' 名 · ' + (target.factors.score != null ? '排序值 '+number(target.factors.score) : '动量 '+percent(target.factors.momentum_20)) : '调出',
      target ? percent(1 / week.targets.length) : '0%', holding?.value != null ? percent(holding.value / day.nav) : holding ? '—' : '0%',
      progress || (status ? explain(status) : '—'), lastEvent ? lastEvent[0] + ' ' + lastEvent[2] : '—']
  })
  return <div className="week-detail"><p>{week.signal_date} 收盘评估 {week.evaluated} 只 · 计划 {week.execution_date} 开盘调仓 · 实际仓位截至 {day.date}</p>
    {!week.targets.length && <p>{week.screen_gaps.length ? '本周无入选股票，部分证券数据缺失。' : '本周无入选股票。'}</p>}
    {Object.keys(week.reasons).length > 0 && <p className="muted">{Object.entries(week.reasons).map(([key, n]) => explain(key) + ' ' + n + ' 只').join(' · ')}</p>}
    {week.targets.filter(t=>t.factors.evidence?.length).map(t=><details key={t.code}><summary>{t.code} · 入选依据与触发日期</summary>
      {t.factors.evidence?.map((e,i)=><p key={i}>{showEvidence(e)}</p>)}</details>)}
    <Rows columns={['证券', '选股结果', '目标权重', '实际权重', '订单执行', '最近一次受阻']} rows={rows} empty="当日空仓，无待执行订单。" />
  </div>
}

export function PortfolioReport({ result }: { result: Result }) {
  const { daily, metrics, portfolio } = result
  const [date, setDate] = useState(daily[daily.length - 1].date)
  const [focus, setFocus] = useState<{ peak: number; trough: number } | null>(null)
  const [tab, setTab] = useState('逐周调仓')
  const [openWeek, setOpenWeek] = useState<string>()
  const day = daily.find(d => d.date === date)!
  const active = weekOn(portfolio.weeks, date)
  const gaps = useMemo(() => [
    ...portfolio.weeks.flatMap(w => w.screen_gaps.map(g => [w.signal_date, g.code, w.signal_date, '选股', g.reasons.map(explain).join('、')])),
    ...daily.flatMap(d => d.reasons.filter(r => r.reason !== 'price_limit_blocked')
      .map(r => [d.date, r.code, r.signal_date || '—', sideName(r.side), explain(r.reason)])),
  ].sort((a, b) => a[0].localeCompare(b[0])), [result])
  function selectDay(value: string) {
    if (focus && (value < daily[focus.peak].date || value > daily[focus.trough].date)) setFocus(null)
    setDate(value)
    setOpenWeek(weekOn(portfolio.weeks, value)?.signal_date)
  }
  function locateDrawdown() {
    const range = drawdownWindow(daily)
    setFocus(range); selectDay(daily[range.trough].date); setTab('逐周调仓')
  }
  return <>
    {portfolio.config.rule && <details className="panel"><summary>本次冻结的选股规则 · {portfolio.config.rule.name}</summary><p>{human(portfolio.config.rule.formula)}</p><p>排序 {human(portfolio.config.rule.rank)} · {portfolio.config.rule.direction==='asc'?'升序':'降序'} · 取前 {portfolio.config.max_selected} 只 · {portfolio.config.rule.engine}</p></details>}
    {result.quality !== 'incomplete' && result.quality_reasons.length > 0 &&
      <p className="notice">回测口径 · {explain(result.quality)} · {result.quality_reasons.map(explain).join('、')}</p>}
    {result.quality === 'incomplete' && <p className="notice" role="status">结果不完整 · {result.quality_reasons.map(explain).join('、')}。受影响的收益与回撤显示为 —。 <button onClick={() => setTab(gaps.length ? '数据缺口' : '逐周调仓')}>查看明细</button></p>}
    <section className="portfolio-metrics" aria-label="回测指标">
      <div><span>累计收益</span><strong>{percent(metrics.cumulative_return)}</strong></div>
      <button type="button" disabled={metrics.max_drawdown == null || metrics.max_drawdown === 0} onClick={locateDrawdown}><span>最大回撤</span><strong>{percent(metrics.max_drawdown)}</strong></button>
      <div><span>期末资产（元）</span><strong>{number(metrics.ending_nav)}</strong></div>
      <div><span>总费用（元）</span><strong>{number(metrics.fees)}</strong></div>
    </section>
    <section className="portfolio-results">
      <article className="panel"><div className="panel-title"><h2>净值与回撤</h2><span className="muted">后复权近似收益</span></div>
        <div className="plot-key"><span>组合净值 · 起点 1</span><span>回撤</span><span>调仓日</span></div>
        <PortfolioChart result={result} selected={date} focus={focus} select={selectDay} />
        {focus && <p className="focus-caption">峰值 {daily[focus.peak].date} 至谷底 {daily[focus.trough].date} <button onClick={() => setFocus(null)}>查看全区间</button></p>}
      </article>
      <article className="panel"><div className="panel-title"><h2>当日持仓</h2></div>
        <label>交易日<select aria-label="交易日" value={date} onChange={e => { setFocus(null); selectDay(e.currentTarget.value) }}>{daily.map(d => <option key={d.date}>{d.date}</option>)}</select></label>
        <dl className="holdings-totals"><dt>组合资产</dt><dd>{number(day.nav)} 元</dd><dt>现金</dt><dd>{number(day.cash)} 元</dd><dt>当日回撤</dt><dd>{percent(day.drawdown)}</dd></dl>
        <Rows columns={['证券', '市值（元）', '权重']} rows={day.holdings.map(h => [h.code, number(h.value), percent(h.value == null ? null : h.value / day.nav)])} empty="当日空仓，组合资产为现金。" />
      </article>
    </section>
    <section className="panel"><nav className="portfolio-tabs" aria-label="回测明细">{['逐周调仓', '成交流水', '数据缺口'].map(t =>
      <button key={t} aria-pressed={t === tab} onClick={() => setTab(t)}>{t}{t === '数据缺口' && gaps.length > 0 ? ' · ' + gaps.length : ''}</button>)}</nav>
      {tab === '成交流水' && <Rows columns={['成交日', '信号日', '证券', '方向', '数量', '成交价', '金额', '费用']}
        rows={result.fills.map(f => [f.date, f.signal_date, f.code, sideName(f.side), number(f.quantity), number(f.price), number(f.gross), number(f.fee)])} empty="区间内无成交。" />}
      {tab === '数据缺口' && <Rows columns={['日期', '证券', '关联信号日', '环节 / 方向', '原因']} rows={gaps} empty="本次回测未记录行情或筛选数据缺口。" />}
      {tab === '逐周调仓' && <div className="week-list">{portfolio.weeks.map((w, i) => {
        const next = portfolio.weeks[i + 1]
        if (focus && (w.execution_date > daily[focus.trough].date || (next && next.execution_date <= daily[focus.peak].date))) return null
        const expanded = openWeek === w.signal_date
        return <div key={w.signal_date}><button className="week-toggle" aria-expanded={expanded} onClick={() => {
          if (expanded) setOpenWeek(undefined)
          else { setOpenWeek(w.signal_date); if (active?.signal_date !== w.signal_date) setDate(w.execution_date) }
        }}><strong>{w.signal_date}</strong><span>入选 {w.targets.length} / {w.evaluated} 只</span><span>{w.execution_date} 起执行 {expanded ? '▴' : '▾'}</span></button>
        {expanded && <WeekDetail week={w} day={day} result={result} />}</div>
      })}</div>}
    </section>
  </>
}
