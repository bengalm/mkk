import { useState } from 'react'
import { api, type AIState, type Advice, type Grid } from './api'
import { DIRECTION, TREND, clock, coin, stamp } from './format'
import { Card, Empty, ErrorText } from './ui'

const INTERVALS = [[15, '每 15 分钟'], [30, '每 30 分钟'], [60, '每 1 小时'], [120, '每 2 小时'], [240, '每 4 小时'], [480, '每 8 小时'], [720, '每 12 小时'], [0, '关闭']] as const

const when = (iso: string) => {
  const d = new Date(iso)
  return d.toDateString() === new Date().toDateString() ? clock(d).slice(0, 5) : stamp(d)
}

function Item({ a }: { a: Advice }) {
  const s = a.signal
  return (
    <li className="border-edge bg-base min-w-0 rounded-lg border p-3">
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <span className="font-semibold text-white">{coin(a.pair)}</span>
        {s && <span>{TREND[s.direction] ?? s.direction}<span className="text-dim ml-2 text-xs">把握 {Math.round(s.confidence * 100)}%</span></span>}
        <span className="text-dim ml-auto text-xs">
          {a.busy ? '分析中' : a.next ? `下次 ${new Date(a.next) <= new Date() ? '即将开始' : when(a.next)}` : ''}
        </span>
      </div>
      {s ? <p className="mt-1.5 text-[13px] leading-relaxed">{s.reason}</p> : !a.error && <p className="text-dim mt-1.5 text-[13px]">等待第一次分析</p>}
      {s && <p className="text-dim mt-1 text-xs">
        {when(s.timestamp)} 的判断。{!a.fresh ? '已过期，方向由内置趋势判断决定。' : s.confidence < 0.6 && s.direction !== 'neutral' ? '把握低于 60%，按双向运行。' : ''}
      </p>}
      {a.error && <div className="mt-1.5"><ErrorText>{a.error}{a.next && `。${when(a.next)} 重试`}</ErrorText></div>}
    </li>
  )
}

export function AICard({ ai, grids, control, refresh }: { ai?: AIState; grids: Grid[]; control: boolean; refresh: () => Promise<void> }) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  if (!ai) return null
  const send = async (path: string, body: object) => {
    setBusy(true)
    setError('')
    try { await api(path, body); await refresh() } catch (e) { setError((e as Error).message) }
    setBusy(false)
  }
  const fixed = grids.filter(g => g.direction !== 'auto' && g.status !== 'halted')
  const custom = !INTERVALS.some(([m]) => m === ai.interval_min)
  return (
    <Card title="AI 趋势" note={ai.configured && ai.model}
      actions={ai.configured && control && (
        <div className="flex items-center gap-2">
          <select aria-label="请求间隔" className="field !mt-0 !w-auto text-xs" disabled={busy} value={ai.interval_min}
            onChange={e => void send('/api/ai/interval', { minutes: +e.target.value })}>
            {custom && <option value={ai.interval_min}>每 {ai.interval_min} 分钟</option>}
            {INTERVALS.map(([m, t]) => <option key={m} value={m}>{t}</option>)}
          </select>
          <button className="btn text-xs" disabled={busy || !ai.interval_min || !ai.pairs.length} onClick={() => void send('/api/ai/run', {})}>立即分析</button>
        </div>
      )}>
      {error && <div className="mb-2"><ErrorText>{error}</ErrorText></div>}
      {!ai.configured ? <p className="text-dim text-[13px]">未启用。在 config.yaml 的 ai 部分填写 api_key 并重启后，方向为「自动判断」的网格会按 AI 的判断决定方向。</p>
        : !ai.pairs.length ? <Empty>没有方向为「自动判断」的运行中网格</Empty>
        : <ul className="grid gap-3 md:grid-cols-2 xl:grid-cols-3">{ai.pairs.map(a => <Item key={a.pair} a={a} />)}</ul>}
      {ai.configured && !ai.interval_min && ai.pairs.length > 0 && <p className="text-dim mt-2 text-xs">已关闭。当前判断过期后，方向由内置趋势判断决定。</p>}
      {ai.configured && fixed.length > 0 && <p className="text-dim mt-2 text-xs">
        不参与分析：{fixed.map(g => `${coin(g.pair)}（固定${DIRECTION[g.direction] ?? g.direction}）`).join('、')}。想用 AI 趋势，在网格列表点「改方向」，选「自动判断」。
      </p>}
    </Card>
  )
}
