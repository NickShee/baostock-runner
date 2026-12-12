import { useEffect, useRef } from 'preact/hooks'
import { createChart, ColorType, LineStyle, type IChartApi, type Time } from 'lightweight-charts'
import type { Result } from './portfolio-model'

type Focus = { peak: number; trough: number }
export function PortfolioChart({ result, selected, focus, select }: {
  result: Result; selected: string; focus: Focus | null; select: (day: string) => void
}) {
  const plot = useRef<HTMLDivElement>(null)
  const band = useRef<HTMLDivElement>(null)
  const cursor = useRef<HTMLDivElement>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const selection = useRef({ selected, focus, select })
  selection.current = { selected, focus, select }
  const positionOverlay = useRef<() => void>(() => {})
  useEffect(() => {
    const element = plot.current!
    const chart = createChart(element, {
      height: 310, width: element.clientWidth,
      layout: { background: { type: ColorType.Solid, color: '#111a2b' }, textColor: '#a6b6cc' },
      grid: { vertLines: { visible: false }, horzLines: { color: '#213047' } },
      rightPriceScale: { visible: true, borderVisible: false, scaleMargins: { top: .09, bottom: .38 } },
      leftPriceScale: { visible: true, borderVisible: false, scaleMargins: { top: .72, bottom: .03 } },
      localization: { locale: 'zh-CN', dateFormat: 'yyyy-MM-dd' },
      crosshair: { horzLine: { visible: false, labelVisible: false } },
      timeScale: { borderColor: '#33445b', fixLeftEdge: true, fixRightEdge: true },
    })
    chartRef.current = chart
    const nav = chart.addLineSeries({ color: '#6bdfbf', lineWidth: 2, title: '', priceLineVisible: false, lastValueVisible: false,
      priceFormat: { type: 'price', precision: 3, minMove: .001 } })
    const dd = chart.addBaselineSeries({ priceScaleId: 'left', baseValue: { type: 'price', price: 0 },
      bottomLineColor: '#f4ad87', bottomFillColor1: '#a16c4933', bottomFillColor2: '#a16c4966',
      topLineColor: '#f4ad87', topFillColor1: 'transparent', topFillColor2: 'transparent', lineWidth: 1, priceLineVisible: false,
      lastValueVisible: false, priceFormat: { type: 'custom', minMove: .01, formatter: (n: number) => n > 0 ? '' : n.toFixed(1) + '%' } })
    dd.createPriceLine({ price: 0, color: '#695249', lineWidth: 1, lineStyle: LineStyle.Dotted, axisLabelVisible: false, title: '' })
    nav.setData(result.daily.map(d => ({ time: d.date, value: d.nav / result.metrics.initial_cash })))
    dd.setData(result.daily.map(d => ({ time: d.date, value: d.drawdown * 100 })))
    nav.setMarkers(result.portfolio.weeks.map(w => ({ time: w.execution_date as Time, position: 'inBar', color: '#c0cef1', shape: 'circle', size: .55 })))
    const scale = chart.timeScale()
    const coordinate = (date: string) => scale.timeToCoordinate(date as Time)
    const place = () => {
      const { selected, focus } = selection.current
      const left = chart.priceScale('left').width()
      const width = scale.width()
      const x = coordinate(selected)
      if (cursor.current) {
        cursor.current.hidden = x == null || x < 0 || x > width
        cursor.current.style.left = (left + (x ?? 0)) + 'px'
      }
      if (!band.current) return
      const a = focus ? coordinate(result.daily[focus.peak].date) : null
      const b = focus ? coordinate(result.daily[focus.trough].date) : null
      band.current.hidden = a == null || b == null || b < 0 || a > width
      if (a != null && b != null) {
        band.current.style.left = (left + Math.max(0, a)) + 'px'
        band.current.style.width = Math.max(0, Math.min(width, b) - Math.max(0, a)) + 'px'
      }
    }
    positionOverlay.current = place
    const dates = new Set(result.daily.map(d => d.date))
    chart.subscribeClick(e => { if (typeof e.time === 'string' && dates.has(e.time)) selection.current.select(e.time) })
    scale.subscribeVisibleLogicalRangeChange(place)
    const observer = new ResizeObserver(() => { chart.resize(element.clientWidth, 310); place() })
    observer.observe(element)
    scale.fitContent()
    place()
    return () => { observer.disconnect(); chart.remove(); chartRef.current = null; positionOverlay.current = () => {} }
  }, [result])
  useEffect(() => {
    const scale = chartRef.current?.timeScale()
    if (focus) scale?.setVisibleLogicalRange({ from: Math.max(-.5, focus.peak - 1), to: focus.trough + 1 })
    else scale?.fitContent()
  }, [focus, result])
  useEffect(() => { positionOverlay.current() }, [selected, focus, result])
  return <div className="portfolio-plot" aria-label="组合净值和回撤共用交易日轴，可点选交易日">
    <div ref={plot} /><div hidden ref={band} className="drawdown-band" /><div hidden ref={cursor} className="day-line" />
  </div>
}
