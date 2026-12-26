import { useMemo, useState } from 'react'
import {
  Area, AreaChart, Bar, BarChart, CartesianGrid, Cell, ComposedChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { usePoll, type Candle, type Day, type EquityPoint, type Grid } from './api'
import { DIRECTION, clock, money, price, signed, stamp, tone } from './format'
import { Card, Empty, Segmented } from './ui'

const AXIS = { tick: { fill: '#94a3b8', fontSize: 11 }, tickLine: false, axisLine: false } as const
const GRID = <CartesianGrid stroke="#1e2b45" vertical={false} />
const GAIN = 'var(--color-gain)'
const LOSS = 'var(--color-loss)'

function Tip({ title, rows }: { title: string; rows: [string, string, string?][] }) {
  return (
    <div className="border-edge bg-raised rounded-lg border px-3 py-2 text-xs shadow-xl">
      <div className="text-dim mb-1">{title}</div>
      {rows.map(([k, v, cls]) => (
        <div key={k} className="flex justify-between gap-5"><span className="text-dim">{k}</span><span className={`tabular-nums ${cls ?? ''}`}>{v}</span></div>
      ))}
    </div>
  )
}

const RANGES = [['24', '24 小时'], ['168', '7 天'], ['720', '30 天']] as const

/** Largest fall from a previous high, in percent. */
function drawdown(points: EquityPoint[]) {
  let peak = 0, worst = 0
  for (const p of points) {
    peak = Math.max(peak, p.equity)
    if (peak > 0) worst = Math.max(worst, (peak - p.equity) / peak)
  }
  return worst * 100
}

export function EquityCard({ enabled }: { enabled: boolean }) {
  const [hours, setHours] = useState<(typeof RANGES)[number][0]>('24')
  const { data } = usePoll<EquityPoint[]>(enabled ? `/api/equity?hours=${hours}` : null, 60_000)
  const points = data ?? []
  const first = points[0]?.equity ?? 0
  const last = points.at(-1)?.equity ?? 0
  const change = last - first
  return (
    <Card title="账户权益曲线" className="xl:col-span-2"
      actions={<Segmented label="时间范围" value={hours} options={RANGES} onChange={setHours} />}
      note={points.length > 1 && <>
        区间 <span className={tone(change)}>{signed(change)} USDT{first > 0 && `（${signed(change / first * 100)}%）`}</span>
        <span className="ml-3">最大回撤 {drawdown(points).toFixed(2)}%</span>
      </>}>
      <div className="h-64">
        {points.length < 2 ? <Empty>{data ? '程序每分钟记录一次权益，运行一会儿后这里会显示曲线' : '加载中'}</Empty> : (
          <ResponsiveContainer>
            <AreaChart data={points} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
              <defs>
                <linearGradient id="eq" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0" stopColor="#22d3ee" stopOpacity={0.22} /><stop offset="1" stopColor="#22d3ee" stopOpacity={0} />
                </linearGradient>
              </defs>
              {GRID}
              <XAxis dataKey="t" type="number" scale="time" domain={['dataMin', 'dataMax']} minTickGap={60} {...AXIS}
                tickFormatter={(t: number) => (hours === '24' ? clock(new Date(t * 1000)).slice(0, 5) : stamp(new Date(t * 1000)).slice(0, 5))} />
              <YAxis width={64} domain={['auto', 'auto']} {...AXIS} tickFormatter={(v: number) => money(v, last < 100 ? 2 : 0)} />
              <Tooltip cursor={{ stroke: '#475569' }} content={({ active, payload }) => {
                const p = payload?.[0]?.payload as EquityPoint | undefined
                return active && p ? <Tip title={stamp(new Date(p.t * 1000))} rows={[['权益', `${money(p.equity)} USDT`]]} /> : null
              }} />
              <Area dataKey="equity" stroke="#22d3ee" strokeWidth={2} fill="url(#eq)" isAnimationActive={false}
                activeDot={{ r: 4, stroke: '#0f172a', strokeWidth: 2 }} />
            </AreaChart>
          </ResponsiveContainer>
        )}
      </div>
    </Card>
  )
}

/** The last n local days, with empty days filled in. */
function calendar(days: Day[], n: number): Day[] {
  const by = new Map(days.map(d => [d.date, d]))
  return Array.from({ length: n }, (_, i) => {
    const d = new Date()
    d.setDate(d.getDate() - (n - 1 - i))
    const date = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
    return by.get(date) ?? { date, trades: 0, wins: 0, closes: 0, net_pnl: 0, total_pnl: 0, fees: 0 }
  })
}

export function DailyCard({ days }: { days?: Day[] }) {
  const data = useMemo(() => calendar(days ?? [], 14), [days])
  const total = data.reduce((s, d) => s + d.net_pnl, 0)
  const closes = data.reduce((s, d) => s + d.closes, 0)
  const wins = data.reduce((s, d) => s + d.wins, 0)
  return (
    <Card title="每日已实现盈亏" note={<>近 14 天 <span className={tone(total)}>{signed(total)} USDT</span>{closes > 0 && <span className="ml-3">胜率 {(wins / closes * 100).toFixed(0)}%</span>}</>}>
      <div className="h-64">
        {!data.some(d => d.trades) ? <Empty>{days ? '近 14 天还没有成交' : '加载中'}</Empty> : (
          <ResponsiveContainer>
            <BarChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
              {GRID}
              <XAxis dataKey="date" minTickGap={24} {...AXIS} tickFormatter={(d: string) => d.slice(5)} />
              <YAxis width={48} {...AXIS} tickFormatter={(v: number) => String(v)} />
              <ReferenceLine y={0} stroke="#475569" />
              <Tooltip cursor={{ fill: '#22d3ee0d' }} content={({ active, payload }) => {
                const d = payload?.[0]?.payload as Day | undefined
                return active && d ? <Tip title={d.date} rows={[['净盈亏', `${signed(d.net_pnl)} USDT`, tone(d.net_pnl)], ['手续费', money(Math.abs(d.fees))],
                  ['成交', `${d.trades} 笔`], ['胜率', d.closes ? `${(d.wins / d.closes * 100).toFixed(0)}%` : '—']]} /> : null
              }} />
              <Bar dataKey="net_pnl" maxBarSize={20} radius={[4, 4, 0, 0]} isAnimationActive={false}>
                {data.map(d => <Cell key={d.date} fill={d.net_pnl < 0 ? LOSS : GAIN} />)}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        )}
      </div>
    </Card>
  )
}

const FRAMES = [['5m', '5 分'], ['15m', '15 分'], ['1H', '1 时'], ['4H', '4 时'], ['1D', '日线']] as const

interface CandleShape { x?: number; y?: number; width?: number; height?: number; payload?: Candle }

/** Drawn over a floating bar from low to high: rising hollow, falling filled. */
function CandleMark({ x = 0, y = 0, width = 0, height = 0, payload: c }: CandleShape) {
  if (!c) return null
  const at = (p: number) => (c.high === c.low ? y : y + (c.high - p) / (c.high - c.low) * height)
  const up = c.close >= c.open
  const color = up ? GAIN : LOSS
  const w = Math.max(1, Math.min(9, width))
  const left = x + (width - w) / 2
  const mid = x + width / 2
  const top = at(Math.max(c.open, c.close))
  const bottom = at(Math.min(c.open, c.close))
  return (
    <g stroke={color} strokeWidth={1}>
      <line x1={mid} x2={mid} y1={y} y2={top} /><line x1={mid} x2={mid} y1={bottom} y2={y + height} />
      <rect x={left} y={top} width={w} height={Math.max(1, bottom - top)} fill={up ? 'var(--color-panel)' : color} />
    </g>
  )
}

export function PriceCard({ grid }: { grid?: Grid }) {
  const [frame, setFrame] = useState<(typeof FRAMES)[number][0]>('15m')
  const { data, error } = usePoll<Candle[]>(grid ? `/api/grids/candles?pair=${encodeURIComponent(grid.pair)}&timeframe=${frame}` : null, 15_000)
  const s = grid?.stats
  const rows = useMemo(() => (data ?? []).map(c => ({ ...c, range: [c.low, c.high] })), [data])
  const levels = s?.grid_prices ?? []
  const last = s?.last_price ?? 0
  // The stop can be far away: include it only where it does not flatten the candles
  const lows = rows.map(c => c.low).concat(levels), highs = rows.map(c => c.high).concat(levels)
  let min = Math.min(...lows), max = Math.max(...highs)
  const span = max - min
  const stop = s?.stop_loss ?? 0
  const stopFits = stop > 0 && stop > min - span * 0.6 && stop < max + span * 0.6
  if (stopFits) { min = Math.min(min, stop); max = Math.max(max, stop) }
  const pad = (max - min) * 0.03
  const line = (y: number, name: string, color: string) => (
    <ReferenceLine key={name} y={y} stroke={color} strokeWidth={1.5} strokeDasharray="6 4"
      label={{ value: `${name} ${price(y, s)}`, position: 'insideTopLeft', fill: '#e2e8f0', fontSize: 11 }} />
  )
  return (
    <Card title={grid ? `${grid.pair} 网格走势` : '网格走势'} className="xl:col-span-2"
      note={s && <>现价 <span className="text-white">{price(last, s)}</span><span className="ml-3">{DIRECTION[s.effective_dir]}</span></>}
      actions={<Segmented label="K 线周期" value={frame} options={FRAMES} onChange={setFrame} />}>
      <div className="h-80">
        {!grid ? <Empty>选择一个网格查看走势</Empty> : !rows.length ? <Empty>{error ? `K 线加载失败：${error.message}` : '加载中'}</Empty> : (
          <ResponsiveContainer>
            <ComposedChart data={rows} margin={{ top: 8, right: 0, bottom: 0, left: 8 }}>
              <XAxis dataKey="timestamp" minTickGap={70} {...AXIS}
                tickFormatter={(t: string) => (frame === '1D' || frame === '4H' ? stamp(new Date(t)).slice(0, 5) : stamp(new Date(t)))} />
              <YAxis orientation="right" width={74} domain={[min - pad, max + pad]} allowDataOverflow {...AXIS} tickFormatter={(v: number) => price(v, s)} />
              {levels.map(p => <ReferenceLine key={p} y={p} stroke={p >= last ? LOSS : GAIN} strokeOpacity={0.35} />)}
              <Tooltip cursor={{ stroke: '#475569' }} content={({ active, payload }) => {
                const c = payload?.[0]?.payload as Candle | undefined
                return active && c ? <Tip title={stamp(new Date(c.timestamp))} rows={[['开', price(c.open, s)], ['高', price(c.high, s)], ['低', price(c.low, s)],
                  ['收', price(c.close, s)], ['涨跌', `${signed((c.close / c.open - 1) * 100)}%`, tone(c.close - c.open)]]} /> : null
              }} />
              <Bar dataKey="range" shape={<CandleMark />} isAnimationActive={false} />
              {stopFits && line(stop, '止损', '#fbbf24')}
              {s && s.inventory_size !== 0 && s.entry_price > 0 && line(s.entry_price, '开仓均价', '#94a3b8')}
              {last > 0 && <ReferenceLine y={last} stroke="#22d3ee" strokeWidth={1} />}
            </ComposedChart>
          </ResponsiveContainer>
        )}
      </div>
      {levels.length > 0 && (
        <div className="text-dim mt-2 flex flex-wrap gap-x-4 gap-y-1 text-xs">
          <Key color={LOSS}>现价上方网格</Key><Key color={GAIN}>现价下方网格</Key><Key color="#22d3ee">现价</Key>
          <span>K 线：空心涨，实心跌</span>
          {stop > 0 && !stopFits && <span>止损 {price(stop, s)}（在图外）</span>}
        </div>
      )}
    </Card>
  )
}

function Key({ color, children }: { color: string; children: string }) {
  return <span className="flex items-center gap-1.5"><i className="h-0.5 w-4 rounded" style={{ background: color }} />{children}</span>
}
