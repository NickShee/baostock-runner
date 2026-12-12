import { RuleEditor } from './RuleEditor'
import { ScreenPreview } from './ScreenPreview'
import { baseline, type RuleSpec } from './screen-rules'
import { render } from 'preact'
import { useEffect, useRef, useState } from 'preact/hooks'
import { createChart, ColorType, IChartApi, CandlestickData, HistogramData } from 'lightweight-charts'
import './style.css'
import { Portfolio, type ScreenSeed } from './Portfolio'
import { csvTemplate } from './portfolio-model'

type AnyRecord = Record<string, any>
type AdjustmentFlag = '3' | '2'

const runnerBase = new URL('../', window.location.href)
const usesHostLogin = runnerBase.pathname !== '/'

const api = async (path: string, options?: RequestInit) => {
  const token = usesHostLogin ? '' : sessionStorage.getItem('baostock_api_token') || ''
  const response = await fetch(new URL(path.slice(1), runnerBase), { ...options, headers: { ...(options?.headers || {}), ...(token ? { Authorization: `Bearer ${token}` } : {}) } })
  const data = await response.json()
  if (!response.ok) throw new Error(data.message || data.error || `请求失败（${response.status}）`)
  return data
}

function formatNumber(value: any) {
  if (value === null || value === undefined || value === '') return '--'
  if (typeof value === 'number') return value.toLocaleString('zh-CN', { maximumFractionDigits: 2 })
  return String(value)
}

const shanghaiTime = new Intl.DateTimeFormat('sv-SE', {
  timeZone: 'Asia/Shanghai', dateStyle: 'short', timeStyle: 'medium',
})

function formatDate(value: any) {
  const date = new Date(value)
  return value && !Number.isNaN(date.valueOf()) ? shanghaiTime.format(date) : '--'
}

const upstreamStates: Record<string, { label: string; tone: string }> = {
  connecting: { label: '上游正在连接', tone: 'warn' },
  connected: { label: '上游正常', tone: 'ok' },
  stalled: { label: '上游请求卡住', tone: 'bad' },
  reconnecting: { label: '上游正在重连', tone: 'warn' },
  retrying: { label: '上游请求重试中', tone: 'warn' },
  recovered: { label: '上游已恢复', tone: 'ok' },
  unavailable: { label: '上游暂不可用', tone: 'bad' },
  offline: { label: '离线模式', tone: 'neutral' },
}

const upstreamOperations: Record<string, string> = {
  query_cash_flow_data: '查询现金流财报',
  session_login: '登录 BaoStock',
  session_logout: '关闭 BaoStock 会话',
  login_verification: '验证登录',
  gateway_startup: '启动连接',
}

function UpstreamStatus({ status }: { status: AnyRecord | null }) {
  const health = status?.gateway?.health
  const restart = status?.last_automatic_restart
  const state = health?.connection_state === 'connected' && restart ? 'recovered' : health?.connection_state
  const indicator = upstreamStates[state] ?? { label: '上游状态未知', tone: 'neutral' }
  return <section className="panel upstream-panel" aria-label="BaoStock 上游与重启记录">
    <div>
      <div className="health" role="status"><i className={indicator.tone} />{indicator.label}</div>
      {health?.stalled_seconds != null && <p className="muted">{upstreamOperations[health.operation] || health.operation} 已 {health.stalled_seconds} 秒无响应</p>}
      {health?.last_successful_contact_at && <p className="muted">上游最近成功响应 {formatDate(health.last_successful_contact_at)} 北京时间</p>}
    </div>
    <div>
      <h2>最近一次自动重启</h2>
      {restart ? <>
        <time dateTime={restart.restarted_at || restart.triggered_at}>{formatDate(restart.restarted_at || restart.triggered_at)} 北京时间</time>
        <p className="muted">上游工作线程 {restart.heartbeat_age_seconds} 秒无心跳，超过 {restart.timeout_seconds} 秒阈值</p>
        {restart.operation && <p className="muted">当时的操作 {upstreamOperations[restart.operation] || restart.operation}</p>}
      </> : <p className="muted">{status ? '暂无自动重启记录' : '重启记录暂不可用'}</p>}
    </div>
  </section>
}

function Metric({ label, value, hint }: { label: string; value: any; hint?: string }) {
  return <div className="metric"><span>{label}</span><strong>{formatNumber(value)}</strong>{hint && <small>{hint}</small>}</div>
}

function App() {
  const [status, setStatus] = useState<AnyRecord | null>(null)
  const [statusError, setStatusError] = useState('')
  const [coverage, setCoverage] = useState<AnyRecord | null>(null)
  const [errors, setErrors] = useState<AnyRecord[]>([])
  const [query, setQuery] = useState('')
  const [stocks, setStocks] = useState<AnyRecord[]>([])
  const [selected, setSelected] = useState<AnyRecord | null>(null)
  const [adjustflag, setAdjustflag] = useState<AdjustmentFlag>('3')
  const [daily, setDaily] = useState<AnyRecord | null>(null)
  const [financials, setFinancials] = useState<AnyRecord | null>(null)
  const [dataset, setDataset] = useState('profit')
  const [loading, setLoading] = useState(false)
  const [refreshing, setRefreshing] = useState(false)
  const [message, setMessage] = useState('')
  const [token, setToken] = useState(() => usesHostLogin ? '' : sessionStorage.getItem('baostock_api_token') || '')
  const [researchDate, setResearchDate] = useState(new Date().toISOString().slice(0, 10))
  const [researchCodes, setResearchCodes] = useState('')
  const [researchMode, setResearchMode] = useState('revised_history')
  const [rule,setRule] = useState<RuleSpec>(baseline)
  const [seed,setSeed] = useState<ScreenSeed>()
  const [count,setCount] = useState(10)
  const [screen, setScreen] = useState<AnyRecord | null>(null)
  const [checkResult, setCheckResult] = useState<AnyRecord | null>(null)
  const [backtest, setBacktest] = useState<AnyRecord | null>(null)
  const [backtestEnd, setBacktestEnd] = useState(new Date().toISOString().slice(0, 10))
  const [limitsFile, setLimitsFile] = useState<File>()
  const [portfolio, setPortfolio] = useState(() => sessionStorage.getItem('baostock.console.tab') === 'portfolio')
  const changeTab = (next: boolean) => {
    setSeed(undefined)
    setPortfolio(next)
    sessionStorage.setItem('baostock.console.tab', next ? 'portfolio' : 'overview')
  }
  const dailyRequest = useRef<{ path: string } | null>(null)
  const searchRequest = useRef(0)
  const loadingStatus = useRef(false)
  const researchDateInitialized = useRef(false)
  const chartRef = useRef<HTMLDivElement>(null)
  const chartApiRef = useRef<IChartApi | null>(null)

  const loadStatus = async () => {
    if (loadingStatus.current) return
    loadingStatus.current = true
    try {
      const nextStatus = await api('/api/dashboard/status', { signal: AbortSignal.timeout(8000) })
      setStatus(nextStatus)
      setStatusError('')
      if (!researchDateInitialized.current && nextStatus.latest_trade_day) { setResearchDate(nextStatus.latest_trade_day); researchDateInitialized.current = true }
    } catch (error) {
      setStatus(null)
      setStatusError((error as Error).message)
    } finally {
      loadingStatus.current = false
    }
  }

  const loadOverview = async () => {
    const [nextCoverage, nextErrors] = await Promise.allSettled([
      api('/api/dashboard/coverage', { signal: AbortSignal.timeout(8000) }),
      api('/api/dashboard/errors', { signal: AbortSignal.timeout(8000) }),
    ])
    if (nextCoverage.status === 'fulfilled') setCoverage(nextCoverage.value)
    if (nextErrors.status === 'fulfilled') setErrors(nextErrors.value.errors || [])
  }

  useEffect(() => {
    void loadStatus()
    void loadOverview()
    const statusTimer = window.setInterval(loadStatus, 5000)
    const overviewTimer = window.setInterval(loadOverview, 30000)
    return () => {
      window.clearInterval(statusTimer)
      window.clearInterval(overviewTimer)
    }
  }, [])

  useEffect(() => {
    const requestId = ++searchRequest.current
    const timer = window.setTimeout(async () => {
      if (!query.trim()) { setStocks([]); return }
      try { const next = (await api(`/api/stocks?q=${encodeURIComponent(query.trim())}`)).data || []; if (requestId === searchRequest.current) setStocks(next) }
      catch (error) { setMessage((error as Error).message) }
    }, 250)
    return () => window.clearTimeout(timer)
  }, [query])

  const loadDaily = async (code: string, flag: AdjustmentFlag) => {
    const request = { path: `/api/stocks/${code}/daily?adjustflag=${flag}` }
    dailyRequest.current = request
    setDaily(null)
    setLoading(true)
    try {
      const value = await api(request.path)
      if (request === dailyRequest.current) setDaily(value)
    } catch (error) {
      if (request === dailyRequest.current) setMessage((error as Error).message)
    } finally {
      if (request === dailyRequest.current) setLoading(false)
    }
  }

  const loadStock = (stock: AnyRecord) => {
    searchRequest.current++
    setStocks([])
    setSelected(stock)
    setFinancials(null)
    setMessage('')
    void loadDaily(stock.code, adjustflag)
  }

  const changeAdjustment = (flag: AdjustmentFlag) => {
    setAdjustflag(flag)
    setMessage('')
    if (selected) void loadDaily(selected.code, flag)
  }

  useEffect(() => {
    if (!selected) return
    let active = true
    api(`/api/stocks/${selected.code}/financials?dataset=${dataset}`)
      .then((value) => { if (active) setFinancials(value) }).catch((error) => { if (active) setMessage(error.message) })
    return () => { active = false }
  }, [selected, dataset])

  const refresh = async () => {
    if (!selected) return
    const path = `/api/stocks/${selected.code}/daily`
    const query = `adjustflag=${adjustflag}`
    setRefreshing(true); setMessage('刷新任务已提交…')
    try {
      const result = await api(`${path}/refresh?${query}`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}',
      })
      for (let i = 0; i < 120; i++) {
        await new Promise((resolve) => setTimeout(resolve, 1000))
        const job = await api(`/api/jobs/${result.job_id}`)
        if (job.status === 'failed') throw new Error(job.error || '刷新失败')
        if (job.status === 'succeeded') {
          if (dailyRequest.current?.path === `${path}?${query}`) {
            setMessage('远端数据刷新完成')
            await loadDaily(selected.code, adjustflag)
          }
          await loadStatus()
          void loadOverview()
          return
        }
      }
      throw new Error(`刷新任务仍在运行（${result.job_id}）`)
    } catch (error) {
      if (dailyRequest.current?.path === `${path}?${query}`) setMessage((error as Error).message)
    }
    finally { setRefreshing(false) }
  }

  const runJob = async (path: string, body: AnyRecord) => {
    const queued = await api(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
    for (let i = 0; i < 120; i++) {
      await new Promise((resolve) => setTimeout(resolve, 500))
      const job = await api(`/api/jobs/${queued.job_id}`)
      if (job.status === 'failed') throw new Error(job.error || '任务失败')
      if (job.status === 'succeeded') return job.result
    }
    throw new Error('任务仍在运行，请稍后通过任务编号查看')
  }
  async function runBacktest(preflight = false) {
    if (!screen) return
    try {
      setMessage('回测任务运行中…')
      const result = await runJob('/api/research/backtests', { preflight, screen_run_ids: [screen.run_id], end_date: backtestEnd, boundaries_csv: await limitsFile?.text() || '' })
      setCheckResult(preflight ? result : null)
      if (preflight) { setMessage("回测预检完成"); return }
      setBacktest(result); setMessage(`回测完成：${result.run_id}`)
    } catch (error) { setMessage((error as Error).message) }
  }
  const download = async (kind: string, runId: string) => {
    try {
      const data = await api(`/api/research/export/${kind}/${runId}`)
      const url = URL.createObjectURL(new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' }))
      const link = document.createElement('a'); link.href = url; link.download = `${kind}-${runId}.json`; link.click()
      URL.revokeObjectURL(url)
    } catch (error) { setMessage((error as Error).message) }
  }

  useEffect(() => {
    if (!chartRef.current) return
    chartApiRef.current?.remove()
    const chart = createChart(chartRef.current, {
      layout: { background: { type: ColorType.Solid, color: '#111a2b' }, textColor: '#9eacc3' },
      grid: { vertLines: { color: '#1e2a40' }, horzLines: { color: '#1e2a40' } },
      width: chartRef.current.clientWidth, height: 360,
      rightPriceScale: { borderColor: '#33415c' }, timeScale: { borderColor: '#33415c' },
    })
    chartApiRef.current = chart
    if (daily?.rows?.length) {
      const candles: CandlestickData[] = daily.rows.filter((row: AnyRecord) => row.date && row.open != null).map((row: AnyRecord) => ({
        time: row.date, open: Number(row.open), high: Number(row.high), low: Number(row.low), close: Number(row.close),
      }))
      const volumes: HistogramData[] = daily.rows.filter((row: AnyRecord) => row.date && row.volume != null).map((row: AnyRecord) => ({ time: row.date, value: Number(row.volume), color: Number(row.close) >= Number(row.open) ? '#ef6a75' : '#43c59e' }))
      chart.addCandlestickSeries({ upColor: '#ef6a75', downColor: '#43c59e', borderVisible: false, wickUpColor: '#ef6a75', wickDownColor: '#43c59e' }).setData(candles)
      chart.addHistogramSeries({ priceFormat: { type: 'volume' }, priceScaleId: '' }).setData(volumes)
      chart.timeScale().fitContent()
    }
    const resize = () => chart.applyOptions({ width: chartRef.current?.clientWidth || 700 })
    window.addEventListener('resize', resize)
    return () => { window.removeEventListener('resize', resize); chart.remove(); chartApiRef.current = null }
  }, [daily, portfolio])

  const fetcher = status?.fetcher || {}
  const currentTask = fetcher.current?.replace(/ \(status=retryable_failed\)$/, '（重试任务）')
  const budget = status?.budget || {}
  const jobs = status?.jobs || {}
  const financialRows = financials?.rows || []
  const financialColumns: string[] = Array.from(new Set<string>(financialRows.flatMap((row: AnyRecord) => Object.keys(row.data || {})))).slice(0, 12)

  return <main className="shell">
    <header className="topbar"><div><p className="eyebrow">BAOSTOCK RUNNER</p><h1>数据服务控制台</h1></div><div className="health"><i className={status ? 'ok' : 'bad'} />{status ? '服务在线' : '连接失败'}<small>{status ? formatDate(status.server_time) : ''}</small></div>{!usesHostLogin && <input type="password" aria-label="API 令牌" placeholder="API 令牌" value={token} onInput={(e) => { const next = (e.target as HTMLInputElement).value; setToken(next); sessionStorage.setItem('baostock_api_token', next) }} />}</header>
    {statusError && <p role="alert" className="notice">{statusError}</p>}
    <nav className="console-tabs" aria-label="数据控制台页面">
      <button aria-pressed={!portfolio} onClick={() => changeTab(false)}>数据概览</button>
      <button aria-pressed={portfolio} onClick={() => changeTab(true)}>组合回测</button>
    </nav>
    {portfolio ? <Portfolio api={api} latest={status?.latest_trade_day} seed={seed} /> : <>
    <UpstreamStatus status={status} />

    <section className="metrics">
      <Metric label="当前采集任务" value={currentTask || '暂无任务'} hint={fetcher.dataset || '等待任务'} />
      <Metric label="今日后台请求" value={budget.fetcher_used_today} hint={`剩余 ${formatNumber(budget.fetcher_left)}`} />
      <Metric label="队列长度" value={status?.gateway?.queue_length ?? '--'} hint={status?.gateway?.circuit_breaker_open ? '熔断已打开' : '正常'} />
      <Metric label="股票数量" value={coverage?.securities} hint={`日线 ${formatNumber(coverage?.daily_bars?.rows)} 条`} />
    </section>
    <section className="panel"><div className="panel-title"><h2>研究筛选</h2><span className="muted">本地数据 · 复权近似收益</span></div>
      <div className="rule-actions"><label>股票池<input value={researchCodes} onInput={e=>setResearchCodes(e.currentTarget.value)} placeholder="固定池代码，留空使用历史沪深300"/></label>
        <label>数据口径<select value={researchMode} onChange={e=>setResearchMode(e.currentTarget.value)}><option value="revised_history">修订历史</option><option value="point_in_time">严格时点</option></select></label>
        <label>取前几只<input type="number" min="1" max="10" value={count} onInput={e=>setCount(e.currentTarget.valueAsNumber)}/></label></div>
      <RuleEditor api={api} value={rule} change={setRule} count={count} changeCount={setCount}/>
      <ScreenPreview api={api} rule={rule} defaultDate={researchDate} mode={researchMode} count={count}
        codes={researchCodes.trim()?researchCodes.trim().toLowerCase().split(/[\s,，、]+/):null} onResult={s=>{setScreen(s);setBacktest(null)}}/>
      {screen && <button type="button" onClick={()=>download('screen',screen.run_id)}>导出筛选 JSON</button>}
      {screen && <button type="button" onClick={()=>{
        changeTab(true)
        setSeed({rule:screen.parameters.rule, mode:screen.mode, codes:researchCodes.trim()?screen.universe.codes:null,
          max_selected:screen.parameters.max_selected, previewDate:screen.asof_date})
      }}>用此规则做组合回测</button>}
      {screen && <details><summary>用本次筛选结果回测</summary>
        <label>结束日期 <input type="date" value={backtestEnd} onInput={e => setBacktestEnd(e.currentTarget.value)} /></label>
        <label>涨跌停价 CSV <input type="file" accept=".csv" onChange={e => setLimitsFile(e.currentTarget.files?.[0])} /></label>
        <a href={csvTemplate} download="后复权涨跌停价模板.csv">下载 CSV 模板</a>
        <button onClick={() => runBacktest(true)}>预检数据</button>
        <button onClick={() => runBacktest()}>运行单次回测</button>
        {checkResult && <p>上次预检 · 选股缺口 {checkResult.screen_gap_count} · 缺开盘价 {checkResult.missing_open.length} · 缺涨跌停价 {checkResult.missing_limits.length}
          {checkResult.no_execution_day && ' · 区间内没有成交日'}
          {checkResult.missing_limits.length > 0 && <a download="后复权涨跌停缺口.csv" href={'data:text/csv;charset=utf-8,' +
            encodeURIComponent('date,code,up,down\n' + checkResult.missing_limits.map((g: AnyRecord) => g.date + ',' + g.code + ',,').join('\n'))}>下载后复权待补清单</a>}</p>}
      </details>}
      {backtest && <><p>质量 {backtest.quality} · 原因 {backtest.quality_reasons?.join(', ') || '--'} · 模型 {backtest.model} · 费用 {backtest.assumptions?.fee_bps}bp · 滑点 {backtest.assumptions?.slippage_bps}bp · 累计收益 {formatNumber(backtest.metrics?.cumulative_return)}</p><button onClick={() => download('backtest', backtest.run_id)}>导出回测 JSON</button><div className="table-wrap"><table><thead><tr><th>日期</th><th>净值</th><th>现金</th><th>原因</th></tr></thead><tbody>{backtest.daily?.map((r: AnyRecord) => <tr key={r.date}><td>{r.date}</td><td>{formatNumber(r.nav)}</td><td>{formatNumber(r.cash)}</td><td>{r.reasons?.map((x: AnyRecord) => `${x.code}: ${x.reason}`).join(', ') || '--'}</td></tr>)}</tbody></table></div></>}
    </section>

    <section className="grid two">
      <article className="panel"><div className="panel-title"><h2>Fetcher 进度</h2><span className={fetcher.running ? 'badge active' : 'badge'}>{fetcher.running ? '运行中' : '空闲/暂停'}</span></div><div className="progress"><span style={{ width: `${fetcher.total ? Math.min(100, fetcher.done / fetcher.total * 100) : 0}%` }} /></div><div className="split"><span>{formatNumber(fetcher.done)} / {formatNumber(fetcher.total)}</span><span>{fetcher.updated_at ? formatDate(fetcher.updated_at) : '--'}</span></div><p className="muted">{currentTask || '暂无状态'}</p><div className="job-list">{Object.entries(jobs).map(([name, value]: [string, any]) => <div className="job" key={name}><span>{name}</span><b>{value.done || 0}</b><small>/ {value.total || 0} 完成</small></div>)}</div></article>
      <article className="panel"><div className="panel-title"><h2>数据覆盖率</h2><span className="muted">本地 SQLite</span></div><div className="coverage"><div><b>{formatNumber(coverage?.daily_bars?.codes)}</b><span>日线覆盖股票</span></div><div><b>{formatNumber(coverage?.financials?.codes)}</b><span>财务覆盖股票</span></div><div><b>{formatNumber(coverage?.financials?.rows)}</b><span>财务记录</span></div></div><dl><dt>日线范围</dt><dd>{coverage?.daily_bars?.start_date || '--'} → {coverage?.daily_bars?.end_date || '--'}</dd><dt>财务年份</dt><dd>{coverage?.financials?.start_year || '--'} → {coverage?.financials?.end_year || '--'}</dd><dt>最后更新</dt><dd>{formatDate(coverage?.financials?.updated_at)}</dd></dl></article>
    </section>

    <section className="panel stock-panel">
      <div className="panel-title"><h2>个股查询</h2><span className="muted">默认只读本地数据</span></div>
      <div className="search-row"><input value={query} onInput={(event) => setQuery((event.target as HTMLInputElement).value)} placeholder="输入股票代码或名称，例如 600000 / 浦发" /><span>{loading ? '加载中…' : selected ? `${selected.code} ${selected.name || ''}` : '请选择股票'}</span></div>
      {stocks.length > 0 && <div className="results">{stocks.map((stock) => <button key={stock.code} onClick={() => { setQuery(''); loadStock(stock) }}><b>{stock.code}</b><span>{stock.name || '未命名'}</span></button>)}</div>}
      {message && <div className="notice">{message}</div>}
      {selected && <>
        <div className="stock-toolbar">
          <h3>{selected.name || selected.code} <small>{selected.code}</small></h3>
          <select aria-label="复权方式" value={adjustflag} onChange={(event) => changeAdjustment(event.currentTarget.value as AdjustmentFlag)}>
            <option value="3">不复权</option>
            <option value="2">前复权</option>
          </select>
          <button className="primary" onClick={refresh} disabled={refreshing}>{refreshing ? '刷新中…' : '刷新远端数据'}</button>
        </div>
        <p className="muted">覆盖状态：{daily?.metadata?.coverage?.status || '--'} · 缺口 {formatNumber(daily?.metadata?.coverage?.unknown)} · 日线最后成功 {formatDate(status?.last_success?.daily_bars?.last_updated)}</p>
        <div ref={chartRef} className="chart" />
        {daily && !daily.rows?.length && <p className="muted empty">暂无{adjustflag === '2' ? '前复权' : '不复权'}日线数据</p>}
        <div className="table-title"><h3>财务数据</h3><select value={dataset} onChange={(event) => setDataset((event.target as HTMLSelectElement).value)}><option value="profit">利润表</option><option value="growth">成长能力</option><option value="balance">资产负债表</option><option value="cash_flow">现金流量表</option></select></div>
        <div className="table-wrap"><table><thead><tr><th>报告期</th>{financialColumns.map((column) => <th key={column}>{column}</th>)}</tr></thead><tbody>{financialRows.map((row: AnyRecord) => <tr key={`${row.year}-${row.quarter}`}><td>{row.year} Q{row.quarter}</td>{financialColumns.map((column) => <td key={column}>{formatNumber(row.data?.[column])}</td>)}</tr>)}</tbody></table>{!financialRows.length && <p className="muted empty">暂无本地财务数据</p>}</div>
      </>}
    </section>
    {errors.length > 0 && <section className="panel errors"><div className="panel-title"><h2>任务错误记录</h2><span className="badge bad-text">{errors.length}</span></div>{errors.slice(0, 5).map((error) => <div className="error-row" key={`${error.dataset}-${error.batch_id}-${error.updated_at}`}><b>{error.dataset}</b><span>{error.batch_id}</span><small>{error.error || '未知错误'} · {formatDate(error.updated_at)} · 下次重试 {formatDate(error.next_retry_at)}</small></div>)}</section>}
    </>}
  </main>
}

render(<App />, document.getElementById('app')!)
