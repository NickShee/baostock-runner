import { useEffect, useRef, useState } from 'preact/hooks'
import { baseline, compare, formula, human, metrics, post, summary, type Api, type Catalog, type Entry, type RuleSpec, type Tree } from './screen-rules'
import './rules.css'

const singleWindow = ['MA','MOM','VOLATILITY','AVG_TURN','PRIOR_HIGH','PRIOR_LOW','PRIOR_VOL']
function Operand({ value, change, label }: { value:string; change:(s:string)=>void; label:string }) {
  const call = /^([A-Z_]+)\(\s*([\d,\s]+)\s*\)$/.exec(value)
  const isConstant = value === '' || /^-?(\d+\.?\d*|\.\d+)$/.test(value)
  const selected = value in metrics ? value : call && call[1] in metrics ? call[1] : isConstant ? 'constant' : 'expression'
  const [raw,setRaw] = useState(false)
  const kind = raw ? 'expression' : selected
  const periods = call?.[2].split(',').map(s=>s.trim()) || []
  return <div className="rule-operand"><select aria-label={label+'指标'} value={kind} onChange={e=>{
    const key=e.currentTarget.value
    setRaw(key==='expression')
    if(key==='expression') return
    change(key==='constant'?'0':singleWindow.includes(key)?key+'(20)':key==='DEA'||key==='DIF'?key+'(12,26,9)':key)
  }}>{Object.entries(metrics).map(([k,v])=><option key={k} value={k}>{v}</option>)}<option value="constant">固定数值</option><option value="expression">自定义算式</option></select>
  {kind==='constant'||kind==='expression' ? <input aria-label={label+'数值或算式'} value={value} onInput={e=>change(e.currentTarget.value)}/> :
    periods.map((v,i)=><input key={i} aria-label={label+(periods.length===1?'周期':['快线周期','慢线周期','信号周期'][i])} type="number" min="1" max="250" value={v}
      onInput={e=>change(kind+'('+periods.map((p,j)=>j===i?e.currentTarget.value:p).join(',')+')')}/>)}
  </div>
}
function Branch({node, change, depth=0}:{node:Tree;change:(n:Tree)=>void;depth?:number}) {
  const current = node.type==='within' ? node.child : node
  const days = node.type==='within' ? node.days : 1
  const wrap = (n:Tree,d=days):Tree=>d===1?n:{type:'within',days:d,child:n}
  const edit=(n:Tree)=>change(wrap(n))
  const type=current.type==='pattern'?current.name:current.type
  return <div className="rule-branch"><div className="rule-branch-head">
    <select aria-label="条件类型" value={type} onChange={e=>{
      const v=e.currentTarget.value
      if(v==='all'||v==='any')edit({type:v,children:current.type==='all'||current.type==='any'?current.children:[current]})
      else if(v==='compare')edit(compare())
      else edit({type:'pattern',name:v,params:v==='BASE_BREAK'?[15,8]:[60,5,5]})
    }}>{current.type==='within'&&<option value="within">嵌套时间条件</option>}<option value="all">全部满足</option><option value="any">任一满足</option><option value="compare">指标比较</option><option value="DOUBLE_BOTTOM">双底突破</option><option value="BASE_BREAK">平台突破</option></select>
    <label>最近 <input aria-label="条件观察天数" type="number" min="1" max="60" value={days} onChange={e=>change(wrap(current,Number(e.currentTarget.value)))}/> 个交易日</label>
  </div>
  {current.type==='within' && <Branch node={current} change={edit} depth={depth+1}/>}
  {(current.type==='all'||current.type==='any') && <><div>{current.children.map((c,i)=><div className="rule-child" key={i}>
    <Branch node={c} depth={depth+1} change={next=>edit({...current,children:current.children.map((old,j)=>i===j?next:old)})}/>
    {current.children.length>1 && <button type="button" onClick={()=>edit({...current,children:current.children.filter((_,j)=>i!==j)})}>移除此项</button>}
  </div>)}</div><div className="rule-actions">
    <button type="button" onClick={()=>edit({...current,children:[...current.children,compare()]})}>添加条件</button>
    {depth<5 && <button type="button" onClick={()=>edit({...current,children:[...current.children,{type:'all',children:[compare()]}]})}>添加条件组</button>}
  </div></>}
  {current.type==='compare' && <div className="rule-comparison"><Operand label="左侧" value={current.left} change={left=>edit({...current,left})}/>
    <select aria-label="比较方式" value={current.op} onChange={e=>edit({...current,op:e.currentTarget.value})}>{['>','>=','<','<=','==','!=','CROSSUP','CROSSDOWN'].map(op=><option key={op} value={op}>{human(op)}</option>)}</select>
    <Operand label="右侧" value={current.right} change={right=>edit({...current,right})}/></div>}
  {current.type==='pattern' && <div className="rule-actions">{current.params.map((p,i)=><label key={i}>{['回看交易日',current.name==='BASE_BREAK'?'平台最大振幅（%）':'两底最大价差（%）','最小间隔（日）'][i]}
    <input type="number" value={p} onInput={e=>edit({...current,params:current.params.map((v,j)=>i===j?Number(e.currentTarget.value):v)})}/></label>)}</div>}
  </div>
}

export function RuleEditor({api,value=baseline,change,count,changeCount}:{api:Api;value?:RuleSpec;change:(r:RuleSpec)=>void;count:number;changeCount:(n:number)=>void}) {
  const [catalog,setCatalog]=useState<Catalog>()
  const [tree,setTree]=useState<Tree>()
  const [edit,setEdit]=useState(false)
  const [mode,setMode]=useState<'visual'|'formula'>('visual')
  const [error,setError]=useState(''), [catalogError,setCatalogError]=useState('')
  const [notice,setNotice]=useState('')
  const [saving,setSaving]=useState(false)
  const [chosen,setChosen]=useState('')
  const [validated,setValidated]=useState('')
  const key=JSON.stringify([value.name,value.formula,value.rank,value.direction,count])
  const written=useRef('')
  function refresh() { void api('/api/research/rules').then(c=>{setCatalog(c);setCatalogError('')}).catch(e=>setCatalogError(e.message)) }
  useEffect(refresh, [api])
  useEffect(()=>{
    const controller=new AbortController()
    const timer=setTimeout(async()=>{
      try {
        const entry=await api('/api/research/rules/validate',{...post({...value,max_selected:count}),signal:controller.signal})
        if(controller.signal.aborted)return
        if(written.current!==value.formula || mode==='formula')setTree(entry.tree)
        setValidated(key); setError('')
      } catch(e){if(!controller.signal.aborted){setValidated('');setError((e as Error).message)}}
    },180)
    return ()=>{clearTimeout(timer);controller.abort()}
  },[key,mode,api])
  function update(next:Partial<RuleSpec>){setNotice('');setError('');change({...value,...next})}
  function editTree(n:Tree){const f=formula(n);written.current=f;setTree(n);update({formula:f})}
  const options=[...(catalog?.templates||[]),...(catalog?.saved||[])]
  const same=(x:Entry)=>x.name===value.name && x.formula.replace(/\s/g,'')===value.formula.replace(/\s/g,'') && x.rank.replace(/\s/g,'')===value.rank.replace(/\s/g,'') && x.direction===value.direction && (!x.saved_at || x.max_selected===count)
  async function save(){
    setSaving(true)
    try {
      const next:Catalog=await api('/api/research/rules',post({...value,max_selected:count}))
      setCatalog(next);setChosen(next.saved.find(same)?.id || '');setNotice('已保存到控制台共享规则库。')
    }
    catch(e){setError((e as Error).message)} finally {setSaving(false)}
  }
  return <section className="rule-editor"><h3>选股规则</h3><div className="rule-actions">
    <label>规则模板<select aria-label="规则模板" value={(options.find(x=>x.id===chosen && same(x)) || options.find(same))?.id||'draft'} onChange={e=>{
      setChosen(e.currentTarget.value)
      const entry=options.find(x=>x.id===e.currentTarget.value)
      if(entry){written.current='';setTree(entry.tree);change({name:entry.name,formula:entry.formula,rank:entry.rank,direction:entry.direction,engine:entry.engine});if(entry.saved_at && entry.max_selected)changeCount(entry.max_selected);setNotice('')}
      else {setEdit(true);setMode('visual');const t=compare();setTree(t);written.current=formula(t);change({name:'自定义规则',formula:formula(t),rank:'CLOSE',direction:'desc'})}
    }}><option value="draft">自定义草稿</option><optgroup label="内置形态">{catalog?.templates.map(t=><option key={t.id} value={t.id}>{t.name}</option>)}</optgroup>
    <optgroup label="已保存的规则">{catalog?.saved.map(t=><option key={t.id} value={t.id}>{t.name} · {t.id.slice(0,6)}</option>)}</optgroup><option value="new">从空白创建</option></select></label>
    <button type="button" onClick={()=>setEdit(!edit)}>{edit?'收起编辑器':'编辑条件'}</button></div>
    {catalogError && <p role="alert">{catalogError} <button type="button" onClick={refresh}>重新载入</button></p>}
    {tree && validated===key && <p className="rule-summary">{summary(tree)}。按{human(value.rank)}{value.direction==='asc'?'升序':'降序'}排列。</p>}
    {edit && <><div className="rule-actions"><label>规则名称<input aria-label="规则名称" value={value.name} maxLength={64} onInput={e=>update({name:e.currentTarget.value})}/></label>
      <button type="button" aria-pressed={mode==='visual'} disabled={mode==='formula'&&validated!==key} onClick={()=>setMode('visual')}>可视化条件</button>
      <button type="button" aria-pressed={mode==='formula'} onClick={()=>setMode('formula')}>公式输入</button></div>
      {mode==='visual' && tree && <Branch node={tree} change={editTree}/>}
      {mode==='formula' && <><label>筛选公式<textarea aria-label="筛选公式" rows={3} value={value.formula} onInput={e=>update({formula:e.currentTarget.value})}/></label>
        <details><summary>公式语法与形态定义</summary><p>用 ALL / ANY 组合条件。WITHIN(5, ALL(...)) 表示近 5 个交易日内同一天满足整组条件。REF(MA(20), 5) 取五日前的均线。</p>
        <p>指标支持 {Object.keys(metrics).join('、')}。周期指标使用括号，如 MOM(20)、DIF(12,26,9)。支持四则运算、ABS、CROSSUP 和 CROSSDOWN。</p>
        <p>BASE_BREAK(15,8) 要求此前 15 日高低区间振幅不超过 8%，当日收盘突破上沿。DOUBLE_BOTTOM(60,5,5) 在此前 60 日寻找两个左右各两日确认的低点，价差不超过 5%，间隔至少 5 日，当日收盘首次突破两底之间的最高价。</p></details></>}
      <div className="rule-actions"><label>排序指标<Operand label="排序" value={value.rank} change={rank=>update({rank})}/></label>
        <label>顺序<select value={value.direction} onChange={e=>update({direction:e.currentTarget.value as 'asc'|'desc'})}><option value="desc">从高到低</option><option value="asc">从低到高</option></select></label>
        <button type="button" disabled={saving||validated!==key} onClick={save}>保存规则版本</button></div></>}
    {notice&&<p role="status">{notice}</p>}{error&&<p role="alert" className="notice">{error}</p>}
  </section>
}
