import { RuleEditor } from './RuleEditor'
import { ScreenPreview } from './ScreenPreview'
import { baseline } from './screen-rules'
import { useEffect, useRef, useState } from 'preact/hooks'
import { PortfolioReport } from './PortfolioReport'
import { csvTemplate, explain, number, type Config, type Result } from './portfolio-model'
import './portfolio.css'

type Api = (path: string, options?: RequestInit) => Promise<any>
type Input = Config & { boundaries_csv?: string }
type Gap = { date: string; code: string }
type Check = { preflight: true; signals: number; missing_limits: Gap[]; missing_open: Gap[]
  screen_gap_count: number; screen_gaps: Gap[]; no_execution_day: boolean }
type Job = { kind: string; status: string; request: Input; result?: { run_id: string } | Check
  error?: string; progress?: { phase: string; week?: number; total: number; date?: string } }
const jobKey = 'baostock.weekly.job'
const marketDate = () => new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Shanghai' }).format(new Date())
function defaults(end: string): Config {
  const start = new Date(end + 'T00:00:00Z')
  start.setUTCDate(start.getUTCDate() - 90)
  return { start_date: start.toISOString().slice(0, 10), end_date: end, codes: null, max_selected: 10,
    initial_cash: 1000000, fee_bps: 10, slippage_bps: 5, mode: 'revised_history', boundary_source: '' }
}
function readJob() { try { return sessionStorage.getItem(jobKey) || '' } catch { return '' } }
export type ScreenSeed = Pick<Config, 'rule'|'mode'|'codes'|'max_selected'> & { previewDate:string }
export function Portfolio({ api, latest, seed }: { api: Api; latest?: string; seed?:ScreenSeed }) {
  const [config, setConfig] = useState(() => ({...defaults(latest || marketDate()), ...(seed && {
    rule:seed.rule, mode:seed.mode, codes:seed.codes, max_selected:seed.max_selected
  })}))
  const [fixed, setFixed] = useState(Array.isArray(seed?.codes))
  const [codes, setCodes] = useState(seed?.codes?.join(', ') || '')
  const [csv, setCsv] = useState('')
  const [reading, setReading] = useState(false)
  const [uploadError, setUploadError] = useState('')
  const fileVersion = useRef(0)
  const fileInput = useRef<HTMLInputElement>(null)
  const [jobId, setJobId] = useState(()=>seed?'':readJob())
  const [busy, setBusy] = useState(Boolean(jobId))
  const [progress, setProgress] = useState('')
  const [error, setError] = useState('')
  const [check, setCheck] = useState<Check>()
  const [result, setResult] = useState<Result>()
  const [editing, setEditing] = useState(true)
  const [exporting, setExporting] = useState(false)
  const submitting = useRef(false)
  const touched = useRef(!!seed)
  useEffect(() => { if (latest && !jobId && !touched.current) setConfig(defaults(latest)) }, [latest])
  function change<K extends keyof Config>(key: K, value: Config[K]) {
    touched.current = true
    setConfig(prev => ({ ...prev, [key]: value }))
  }
  useEffect(() => {
    if (!jobId) return
    const controller = new AbortController()
    let timer: number, restore = true
    async function poll() {
      try {
        const job: Job = await api('/api/jobs/' + jobId + (restore ? '?include_input=1' : ''), { signal: controller.signal })
        if (controller.signal.aborted) return
        if (job.kind !== 'weekly_portfolio') throw new Error('任务类型不匹配')
        if (restore) {
          const { boundaries_csv, ...params } = job.request
          setConfig(params); setFixed(Array.isArray(params.codes)); setCodes(params.codes?.join(', ') || '')
          setCsv(boundaries_csv || ''); restore = false
        }
        if (job.status === 'failed') {
          setError(job.error || '任务失败'); setBusy(false); setProgress(''); return
        }
        if (job.status === 'succeeded' && job.result) {
          if ('preflight' in job.result) {
            setCheck(job.result); setBusy(false); setProgress(''); setError(''); return
          }
          const report: Result = await api('/api/research/portfolios/' + job.result.run_id, { signal: controller.signal })
          if (controller.signal.aborted) return
          setResult(report); setEditing(false); setBusy(false); setProgress(''); setError(''); return
        }
        const p = job.progress
        setProgress(p?.phase === 'screen' ? '正在筛选第 ' + p.week + ' / ' + p.total + ' 周 · ' + p.date :
          p?.phase === 'nav' ? '正在计算净值' : '等待本地研究任务执行…')
        setError('')
      } catch (e) {
        if (controller.signal.aborted) return
        const message = (e as Error).message
        if (message === 'job not found' || message === '任务类型不匹配') {
          setBusy(false); setProgress(''); setError('无法恢复该任务，可重新运行。'); return
        }
        setError(message + '。正在重新连接任务…')
      }
      timer = window.setTimeout(poll, 1200)
    }
    void poll()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [jobId, api])
  async function submit(preflight = false) {
    if (submitting.current || busy || reading || uploadError) return
    setError('')
    const list = fixed ? [...new Set(codes.toLowerCase().trim().split(/[\s,，、]+/).filter(Boolean))] : null
    if (list && (!list.length || list.some(c => !/^(sh|sz|bj)\.\d{6}$/.test(c)))) { setError('请输入带交易所前缀的证券代码。'); return }
    if (config.start_date >= config.end_date) { setError('结束日期必须晚于开始日期。'); return }
    const body = JSON.stringify({ ...config, preflight, rule:config.rule || baseline, codes: list, boundaries_csv: csv })
    if (new Blob([body]).size > 1048576) { setError('请求超过 1 MiB，请仅保留本次区间和股票池所需的 CSV 行。'); return }
    setCheck(undefined)
    submitting.current = true; touched.current = true; setBusy(true); setProgress('正在提交回测…')
    try {
      const job = await api('/api/research/portfolios', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body })
      try { sessionStorage.setItem(jobKey, job.job_id) } catch { /* Current session still works. */ }
      setResult(undefined); setJobId(job.job_id)
    } catch (e) { setError((e as Error).message); setBusy(false); setProgress('') }
    finally { submitting.current = false }
  }
  async function upload(file?: File) {
    const version = ++fileVersion.current
    setUploadError(''); setCsv(''); change('boundary_source', file?.name || ''); setReading(!!file)
    if (!file) return
    try {
      if (file.size > 1048576 || file.size === 0) throw new Error('请选择非空且不超过 1 MiB 的 CSV 文件。')
      const text = await file.text()
      if (version === fileVersion.current) setCsv(text)
    } catch (e) { if (version === fileVersion.current) setUploadError((e as Error).message) }
    finally { if (version === fileVersion.current) setReading(false) }
  }
  async function download() {
    if (!result) return
    setExporting(true); setError('')
    try {
      const data = await api('/api/research/export/backtest/' + result.run_id)
      const url = URL.createObjectURL(new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' }))
      const a = document.createElement('a'); a.href = url; a.download = '组合回测-' + result.run_id + '.json'; a.click()
      setTimeout(() => URL.revokeObjectURL(url), 1000)
    } catch (e) { setError((e as Error).message) } finally { setExporting(false) }
  }
  const confirmed = result?.portfolio.config
  return <div className="portfolio"><section className="panel portfolio-config">
    <div className="panel-title"><h2>组合回测</h2>{result && <div className="portfolio-actions">
      <button type="button" onClick={() => setEditing(!editing)}>{editing ? '收起参数' : '调整参数再跑'}</button>
      <button type="button" onClick={download} disabled={exporting}>{exporting ? '正在导出…' : '导出 JSON'}</button></div>}</div>
    {confirmed && <p className="run-summary">{confirmed.rule?.name || baseline.name} · {confirmed.codes ? '固定池 ' + confirmed.codes.length + ' 只' : '历史沪深 300'} · {confirmed.start_date} 至 {confirmed.end_date} · 每周等权，最多 {confirmed.max_selected} 只 · 初始 {number(confirmed.initial_cash)} 元 · {explain(result!.signal_quality)} · 涨跌停价来源：{confirmed.boundary_source || '未导入'}</p>}
    {editing && <form onInput={() => setCheck(undefined)} onSubmit={e => { e.preventDefault(); void submit() }}><fieldset disabled={busy}>
      <div className="portfolio-fields">
        <label>股票池<select value={fixed ? 'fixed' : 'hs300'} onChange={e => {
          touched.current = true
          const isFixed = e.currentTarget.value === 'fixed'
          setFixed(isFixed)
          if (isFixed) change('mode', 'revised_history')
        }}>
          <option value="hs300">历史沪深 300</option><option value="fixed">固定股票池</option></select></label>
        <label>开始日期<input required type="date" value={config.start_date} onInput={e => change('start_date', e.currentTarget.value)} /></label>
        <label>结束日期<input required type="date" max={marketDate()} value={config.end_date} onInput={e => change('end_date', e.currentTarget.value)} /></label>
        <label>持股数<input required type="number" min="1" max="10" value={config.max_selected} onInput={e => change('max_selected', e.currentTarget.valueAsNumber)} /></label>
      </div>
      {fixed && <label>证券代码<input required value={codes} placeholder="sh.600000, sz.000001" onInput={e => setCodes(e.currentTarget.value)} /></label>}
      <RuleEditor api={api} value={config.rule} change={r=>change('rule',r)} count={config.max_selected} changeCount={n=>change('max_selected',n)}/>
      <ScreenPreview api={api} rule={config.rule} defaultDate={seed?.previewDate || config.end_date} mode={config.mode} count={config.max_selected}
        codes={fixed?codes.toLowerCase().split(/[\s,，、]+/).filter(Boolean):null}/>
      <p className="portfolio-rule">每周最后一个交易日收盘选股，下一交易日开盘尝试等权调仓。</p>
      <details><summary>交易假设</summary><div className="portfolio-fields">
        <label>初始资金（元）<input required type="number" min=".01" max="1000000000000" step=".01" value={config.initial_cash} onInput={e => change('initial_cash', e.currentTarget.valueAsNumber)} /></label>
        <label>费率（基点）<input required type="number" min="0" max="100" step="any" value={config.fee_bps} onInput={e => change('fee_bps', e.currentTarget.valueAsNumber)} /></label>
        <label>滑点（基点）<input required type="number" min="0" max="100" step="any" value={config.slippage_bps} onInput={e => change('slippage_bps', e.currentTarget.valueAsNumber)} /></label>
        <label>筛选数据口径<select value={config.mode} onChange={e => change('mode', e.currentTarget.value)}><option value="revised_history">修订历史</option><option value="point_in_time" disabled={fixed}>历史时点</option></select></label>
      </div><p className="muted">10 基点等于 0.10%。使用后复权价格近似收益，未成交订单最多等待 3 个交易日。</p></details>
      <div className="boundary-input"><label>涨跌停价 CSV<input ref={fileInput} type="file" accept=".csv,text/csv" onChange={e => void upload(e.currentTarget.files?.[0])} /></label>
        {csv && <label>数据来源<input required value={config.boundary_source} onInput={e => change('boundary_source', e.currentTarget.value)} /></label>}
        {(csv || uploadError) && <button type="button" onClick={() => {
          if (fileInput.current) fileInput.current.value = ''
          void upload()
        }}>移除 CSV</button>}
        <a href={csvTemplate} download="后复权涨跌停价模板.csv">下载 CSV 模板</a>
      </div>
      <p className="muted">请使用与后复权开盘价相同口径的涨跌停价。缺少对应价格的订单会记录为未成交。</p>
      {uploadError && <p className="notice" role="alert">{uploadError}</p>}
      <button type="button" disabled={busy || reading || !!uploadError} onClick={() => void submit(true)}>预检回测数据</button>
      {check && <div className="notice" role="status">
        {check.signals} 周信号 · 选股缺口 {check.screen_gap_count} · 缺开盘价 {check.missing_open.length} · 缺涨跌停价 {check.missing_limits.length}
        <p>预检覆盖目标与上周入选证券的三日候选成交窗口，含可能无需成交的日期。请按后复权口径补齐价格。</p>
        {check.missing_limits.length > 0 && <a download="后复权涨跌停缺口.csv" href={'data:text/csv;charset=utf-8,' +
          encodeURIComponent('date,code,up,down\n' + check.missing_limits.map(g => g.date + ',' + g.code + ',,').join('\n'))}>下载待补价格清单</a>}
        {[...check.screen_gaps, ...check.missing_open, ...check.missing_limits].slice(0, 10).map(g => <div>{g.date} · {g.code}</div>)}
      </div>}
      <button className="primary" type="submit" disabled={busy || reading || !!uploadError}>{busy ? '任务运行中…' : '运行回测'}</button>
    </fieldset></form>}
    {progress && <p role="status" className="notice">{progress} {jobId && <small>任务 {jobId}</small>}</p>}
    {error && <p role="alert" className="notice">{error}</p>}
  </section>{result && <PortfolioReport key={result.run_id} result={result} />}</div>
}
