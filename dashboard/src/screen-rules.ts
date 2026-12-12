export type RuleSpec = { name: string; formula: string; rank: string; direction: 'asc' | 'desc'; engine?: string; max_selected?:number }
export type Tree = { type: 'all' | 'any'; children: Tree[] } | { type: 'within'; days: number; child: Tree } |
  { type: 'compare'; left: string; op: string; right: string } | { type: 'pattern'; name: string; params: number[] }
export type Entry = RuleSpec & { id: string; tree: Tree; saved_at?: string }
export type Catalog = { templates: Entry[]; saved: Entry[] }
export type Api = (path: string, options?: RequestInit) => Promise<any>
export type Evidence = { date: string; expression: string; matched: boolean | null; left?: number | null; right?: number | null;
  previous_left?: number | null; previous_right?: number | null; [other: string]: unknown }
export const baseline: RuleSpec = { name: '动量与质量', formula: 'ALL(MOM(20) > 0, ROE > 0, CFO_NP > 0)', rank: 'MOM(20)', direction: 'desc' }
export const compare = (): Tree => ({ type: 'compare', left: 'CLOSE', op: '>', right: 'MA(20)' })
export const metrics: Record<string,string> = {
  CLOSE:'收盘价', OPEN:'开盘价', HIGH:'最高价', LOW:'最低价', VOLUME:'成交量', TURN:'换手率',
  MA:'收盘均线', MOM:'动量（%）', VOLATILITY:'年化波动率（%）', AVG_TURN:'平均换手率', PRIOR_HIGH:'此前最高价',
  PRIOR_LOW:'此前最低价', PRIOR_VOL:'此前均量', DIF:'MACD 快慢线之差', DEA:'MACD 信号线', ROE:'净资产收益率', CFO_NP:'经营现金流净额与净利润之比',
}
export function formula(n: Tree): string {
  if (n.type === 'compare') return n.op.startsWith('CROSS') ? n.op+'('+n.left+', '+n.right+')' : n.left+' '+n.op+' '+n.right
  if (n.type === 'pattern') return n.name+'('+n.params.join(', ')+')'
  if (n.type === 'within') return 'WITHIN('+n.days+', '+formula(n.child)+')'
  return n.type.toUpperCase()+'('+n.children.map(formula).join(', ')+')'
}
const terms: Record<string,string> = {...metrics, CROSSUP:'上穿', CROSSDOWN:'下穿', REF:'向前取值', ABS:'绝对值',
  BASE_BREAK:'平台突破', DOUBLE_BOTTOM:'双底突破', ALL:'全部满足', ANY:'任一满足', WITHIN:'近期发生'}
export const human = (s: string) => s.replace(/[A-Z_]+/g, k=>terms[k] || k)
export function summary(n: Tree): string {
  if (n.type === 'compare') return human(n.left)+' '+(terms[n.op] || n.op)+' '+human(n.right)
  if (n.type === 'pattern') return n.name === 'BASE_BREAK' ? '突破此前 '+n.params[0]+' 日平台，振幅上限 '+n.params[1]+'%' :
    '双底首次突破颈线，回看 '+n.params[0]+' 日、两底价差上限 '+n.params[1]+'%、间隔至少 '+n.params[2]+' 日'
  if (n.type === 'within') return '最近 '+n.days+' 个交易日中至少一天满足「'+summary(n.child)+'」'
  return '（'+n.children.map(summary).join(n.type==='all'?' 且 ':' 或 ' )+'）'
}
export function showEvidence(e: Evidence) {
  const fmt=(v:unknown)=>typeof v==='number' ? v.toLocaleString('zh-CN',{maximumFractionDigits:5}) : v==null ? '缺数据' : String(v)
  const measurements = 'left' in e ? '实际 '+fmt(e.left)+'，对照 '+fmt(e.right) : ''
  const previous = 'previous_left' in e ? '前日 '+fmt(e.previous_left)+' / '+fmt(e.previous_right) : ''
  const stages = Object.keys(e).filter(k=>/[\u4e00-\u9fff]/.test(k)).map(k=>k+' '+fmt(e[k])).join(' · ')
  return [e.date, human(e.expression), e.matched==null?'缺数据':e.matched?'满足':'未满足',measurements,previous,stages].filter(Boolean).join(' · ')
}
export const post = (body: unknown): RequestInit => ({method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)})
