import { useEffect, useRef, useState } from 'preact/hooks'
import { explain, number } from './portfolio-model'
import { baseline, human, post, showEvidence, type Api, type RuleSpec, type Evidence } from './screen-rules'

type Row = {code:string;status:string;rank:number|null;reasons:string[];factors:{score?:number; condition_matched?:boolean; evidence?:Evidence[]}}
type Screen = {run_id:string;rule_version:string; results:Row[];parameters:{rule?:RuleSpec};quality:string}
const labels:Record<string,string>={selected:'入选',not_matched:'未入选',excluded:'已排除',insufficient_data:'缺数据'}
export function ScreenPreview({api,rule=baseline,defaultDate,codes,mode,count,onResult}:{api:Api;rule?:RuleSpec;defaultDate:string;codes:string[]|null;mode:string;count:number;onResult?:(s:Screen|null)=>void}){
  const [date,setDate]=useState(defaultDate),[busy,setBusy]=useState(false),[error,setError]=useState('')
  const [screen,setScreen]=useState<Screen>(),[limit,setLimit]=useState(30),[filter,setFilter]=useState('all')
  const abort=useRef<AbortController>()
  const generation=useRef(0)
  const callback=useRef(onResult);callback.current=onResult
  const key=JSON.stringify([rule,date,codes,mode,count])
  useEffect(()=>{setDate(defaultDate)},[defaultDate])
  useEffect(()=>{
    generation.current++;abort.current?.abort();setBusy(false);setScreen(undefined);setError('');setLimit(30);setFilter('all');callback.current?.(null)
    return ()=>{generation.current++;abort.current?.abort()}
  },[key])
  async function preview(){
    if(busy)return
    const version=generation.current
    const c=new AbortController();abort.current=c;setBusy(true);setError('')
    try {
      const queued=await api('/api/research/screens',{...post({asof_date:date,codes,mode,max_selected:count,rule,compact:true}),signal:c.signal})
      while(!c.signal.aborted){
        const job=await api('/api/jobs/'+queued.job_id,{signal:c.signal})
        if(generation.current!==version)return
        if(job.status==='failed')throw Error(job.error||'筛选失败')
        if(job.status==='succeeded'){setScreen(job.result);callback.current?.(job.result);return}
        await new Promise(resolve=>setTimeout(resolve,800))
      }
    }catch(e){if(!c.signal.aborted)setError((e as Error).message)}
    finally{if(generation.current===version)setBusy(false)}
  }
  const rows=screen?.results||[]
  const matched=rows.filter(r=>r.factors.condition_matched===true||r.status==='selected'||r.reasons.includes('rank_limit')).length
  const visible=rows.filter(r=>filter==='all'||r.status===filter)
  return <section className="rule-preview"><div className="rule-actions">
    <label>预览交易日<input type="date" aria-label="预览交易日" value={date} onInput={e=>setDate(e.currentTarget.value)}/></label>
    <button type="button" disabled={busy||!date} onClick={preview}>{busy?'正在筛选…':'单日预览'}</button></div>
    {error&&<p role="alert" className="notice">{error}</p>}
    {screen&&<><p role="status">股票池 {rows.length} 只 · 条件命中 {matched} 只 · 最终入选 {rows.filter(r=>r.status==='selected').length} 只 · 缺数据 {rows.filter(r=>r.status==='insufficient_data').length} 只</p>
      <label>显示结果<select value={filter} onChange={e=>{setFilter(e.currentTarget.value);setLimit(30)}}><option value="all">全部证券</option>{Object.entries(labels).map(([s,l])=><option key={s} value={s}>{l}</option>)}</select></label>
      {visible.slice(0,limit).map(r=><details key={r.code}><summary>{r.code} · {labels[r.status]}{r.rank?' · 第 '+r.rank+' 名':''} · 排序值 {number(r.factors.score)}</summary>
        <p>{human(screen.parameters.rule?.rank||'MOM(20)')} · {r.reasons.map(explain).join('、')||'通过筛选'}</p>
        {r.factors.evidence?.map((e,i)=><p key={i}>{showEvidence(e)}</p>)}</details>)}
      {visible.length>limit&&<button type="button" onClick={()=>setLimit(limit+40)}>显示更多</button>}</>}
  </section>
}
