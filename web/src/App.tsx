import { useEffect, useState, type FormEvent, type ReactNode } from 'react'
import { AICard } from './AICard'
import { ScreenCard } from './ScreenCard'
import { token, usePoll, type AIState, type Day, type Grid, type Grids, type Params, type Trade } from './api'
import { DailyCard, EquityCard, PriceCard } from './charts'
import { CreateDialog, DirectionDialog, EditDialog, StopDialog } from './dialogs'
import { clock, coin, money, price, runtime, signed, stamp, tone, DIRECTION, TREND } from './format'
import { GridTable, type Action } from './GridTable'
import { Card, Empty, ErrorText, Field } from './ui'

function Login({ wrong, onSubmit }: { wrong: boolean; onSubmit: (t: string) => void }) {
  const [value, setValue] = useState('')
  const submit = (e: FormEvent) => { e.preventDefault(); onSubmit(value.trim()) }
  return (
    <main className="flex min-h-screen items-center justify-center p-4">
      <form onSubmit={submit} className="card w-full max-w-sm space-y-4 p-6">
        <h1 className="text-lg font-semibold text-white">MKK 量化交易终端</h1>
        <Field label="访问令牌（config.yaml 里的 server.token）">
          <input type="password" autoFocus required autoComplete="current-password" className="field text-sm" value={value} onChange={e => setValue(e.target.value)} />
        </Field>
        <ErrorText>{wrong && '访问令牌不正确'}</ErrorText>
        <button className="btn btn-primary w-full py-2">进入</button>
      </form>
    </main>
  )
}

function Kpi({ label, value, sub, cls = 'text-white' }: { label: string; value: string; sub?: ReactNode; cls?: string }) {
  return (
    <div className="card px-4 py-3">
      <div className="text-dim text-xs">{label}</div>
      <div className={`mt-1 text-2xl font-semibold ${cls}`}>{value}</div>
      <div className="text-dim mt-0.5 min-h-4 text-xs">{sub}</div>
    </div>
  )
}

function Details({ grid }: { grid?: Grid }) {
  const s = grid?.stats
  if (!grid || !s) return <Card title="网格详情"><Empty>{grid?.error ?? '选择一个网格查看详情'}</Empty></Card>
  const rows: [string, ReactNode][] = [
    ['已实现盈亏', <span className={tone(s.profit)}>{signed(s.profit)}</span>],
    ['浮动盈亏', <span className={tone(s.unrealized)}>{signed(s.unrealized)}</span>],
    ['开仓均价', s.inventory_size ? price(s.entry_price, s) : '—'],
    ['持仓 / 上限', `${Math.abs(s.inventory_size)} / ${s.max_position || '未限制'} 张`],
    ['每格数量', `${s.quantity} 张`],
    ['当前间距', `${s.spacing_pct}%`],
    ['方向设置', DIRECTION[grid.direction] ?? grid.direction],
    ['ATR', price(s.atr, s)],
    ['OKX 止损单', !s.inventory_size ? '无持仓' : s.exchange_stop ? '已挂' : <span className="text-loss-ink">未挂</span>],
    ['重建次数', s.rebuilds],
    ['运行时间', runtime(s.runtime_hours)],
  ]
  if (s.ai_signal) rows.push(['AI 信号', `${TREND[s.ai_direction] ?? s.ai_direction} ${Math.round(s.ai_confidence * 100)}%`])
  return (
    <Card title={`${coin(grid.pair)} 网格详情`}>
      <dl className="divide-edge/70 divide-y text-[13px] tabular-nums">
        {rows.map(([k, v]) => <div key={k} className="flex justify-between py-[7px]"><dt className="text-dim">{k}</dt><dd>{v}</dd></div>)}
      </dl>
    </Card>
  )
}

function Trades({ trades, grids }: { trades?: Trade[] | null; grids: Grid[] }) {
  const list = (trades ?? []).slice(0, 50)
  return (
    <Card title="最近成交" note={list.length > 0 && `${list.length} 笔`}>
      {!list.length ? <Empty>{trades === undefined ? '加载中' : '还没有成交'}</Empty> : (
        <div className="-mx-4 max-h-80 overflow-auto">
          <table className="w-full text-right text-[13px] whitespace-nowrap tabular-nums [&_td]:px-4 [&_td]:py-2 [&_th]:px-4 [&_th]:py-2 [&_th]:font-medium">
            <thead className="bg-panel text-dim sticky top-0 text-xs"><tr><th className="text-left">时间</th><th className="text-left">交易对</th><th className="text-left">方向</th><th>价格</th><th>数量</th><th>手续费</th><th>盈亏</th></tr></thead>
            <tbody>{list.map(t => (
              <tr key={t.id} className="border-edge/60 border-t">
                <td className="text-dim text-left">{stamp(new Date(t.timestamp))}</td><td className="text-left">{coin(t.pair)}</td>
                <td className="text-left">{t.side === 'buy' ? '买入' : '卖出'}</td>
                <td>{grids.find(g => g.pair === t.pair)?.stats ? price(t.price, grids.find(g => g.pair === t.pair)?.stats) : String(t.price)}</td>
                <td>{t.amount}</td><td className="text-dim">{money(Math.abs(t.fee), 4)}</td>
                <td className={tone(t.pnl)}>{t.pnl ? signed(t.pnl) : '—'}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
      )}
    </Card>
  )
}

export default function App() {
  const [auth, setAuth] = useState(token.get())
  return <Terminal key={auth} onAuth={t => { token.set(t); setAuth(t) }} />
}

function Terminal({ onAuth }: { onAuth: (t: string) => void }) {
  const live = usePoll<Grids>('/api/grids', 4000)
  const ready = !!live.data
  const days = usePoll<Day[] | null>(ready ? '/api/pnl' : null, 30_000)
  const trades = usePoll<Trade[] | null>(ready ? '/api/trades' : null, 10_000)
  const ai = usePoll<AIState>(live.data?.available ? '/api/ai' : null, 5000)
  const [picked, setPicked] = useState<string>()
  const [dialog, setDialog] = useState<Action | { kind: 'create'; pair?: string; params?: Params }>()
  const [toast, setToast] = useState<{ text: string; warning: boolean }>()
  useEffect(() => {
    if (!toast || toast.warning) return
    const t = window.setTimeout(() => setToast(undefined), 5000)
    return () => window.clearTimeout(t)
  }, [toast])

  if (live.error?.status === 401) return <Login wrong={!!token.get()} onSubmit={onAuth} />

  const d = live.data
  const grids = d?.grids ?? []
  const selected = grids.find(g => g.pair === picked) ?? grids[0]
  const active = grids.filter(g => g.status !== 'halted' && g.stats)
  const sum = (f: (g: Grid) => number) => active.reduce((n, g) => n + f(g), 0)
  const equity = active.find(g => g.stats!.equity)?.stats?.equity ?? 0
  const pnl = sum(g => g.stats!.pnl), unrealized = sum(g => g.stats!.unrealized), invested = sum(g => g.stats!.capital)
  const now = new Date()
  const today = days.data?.find(x => x.date === `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`)
  const close = () => setDialog(undefined)
  const done = (text: string, warning = false, pair?: string) => { close(); if (pair) setPicked(pair); setToast({ text, warning }); void live.refresh() }

  return (
    <div className="mx-auto max-w-[1720px] space-y-4 p-4 lg:px-6">
      <header className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <h1 className="flex items-center gap-2.5 text-lg font-semibold text-white">
          <svg viewBox="0 0 32 32" className="size-7" aria-hidden="true"><path d="M5 22l7-8 6 5 9-11" fill="none" stroke="#22d3ee" strokeWidth="3" strokeLinecap="round" strokeLinejoin="round" /></svg>
          MKK 量化交易终端
        </h1>
        {d?.available && <span className={`rounded-full border px-2.5 py-0.5 text-xs ${d.testnet ? 'border-cyan-400/30 bg-cyan-400/10 text-cyan-300' : 'border-amber-400/40 bg-amber-400/10 text-amber-300'}`}>{d.testnet ? '模拟盘' : '实盘'}</span>}
        <div className="text-dim ml-auto flex items-center gap-3 text-xs" role="status">
          <span className="flex items-center gap-1.5">
            <i className={`size-2 rounded-full ${live.error ? 'bg-red-500' : ready ? 'bg-cyan-400' : 'bg-slate-500'}`} />
            {live.error ? '连接中断，正在重试' : live.at ? `更新于 ${clock(live.at)}` : '连接中'}
          </span>
          {token.get() && <button className="btn px-2.5 py-1 text-xs" onClick={() => onAuth('')}>退出登录</button>}
        </div>
      </header>

      {toast && <div role="alert" className={`flex items-center justify-between gap-4 rounded-lg border px-4 py-2.5 ${toast.warning ? 'border-amber-400/40 bg-amber-400/10 text-amber-200' : 'border-cyan-400/40 bg-cyan-400/10 text-cyan-200'}`}>
        {toast.text}<button className="text-xs underline" onClick={() => setToast(undefined)}>关闭</button></div>}
      {d?.available && !d.control && <p className="text-dim text-xs">只读模式：在 config.yaml 设置 server.token 并重启后，才能在这里启动和停止网格。</p>}

      {d?.daily?.locked && <div role="alert" className="rounded-lg border border-red-400/40 bg-red-400/10 px-4 py-2.5 text-red-200">
        今天的网格亏损达到每日上限 {money(d.daily.limit)} USDT（目前已实现 {signed(d.daily.pnl)}），全部网格已停止并平仓。明天可以在这里重新启动。</div>}

      <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
        <Kpi label="账户权益（USDT）" value={equity ? money(equity) : '—'} />
        <Kpi label="今日已实现（USDT）" value={days.data === undefined ? '—' : signed(today?.net_pnl ?? 0)} cls={tone(today?.net_pnl ?? 0)} sub={`${today ? `${today.trades} 笔成交` : '今天没有成交'}${d?.daily?.limit ? `，亏 ${d.daily.limit} 停止` : ''}`} />
        <Kpi label="运行网格盈亏（USDT）" value={ready ? signed(pnl) : '—'} cls={tone(pnl)} sub={invested > 0 && `投入的 ${signed(pnl / invested * 100)}%`} />
        <Kpi label="浮动盈亏（USDT）" value={ready ? signed(unrealized) : '—'} cls={tone(unrealized)} sub={`${active.filter(g => g.stats!.inventory_size).length} 个持仓`} />
        <Kpi label="投入资金（USDT）" value={ready ? money(invested) : '—'} sub={equity > 0 && `权益的 ${(invested / equity * 100).toFixed(1)}%`} />
        <Kpi label="运行中的网格" value={ready ? String(grids.filter(g => g.status === 'running').length) : '—'} sub={`共 ${grids.length} 个，挂单 ${sum(g => g.stats!.active_orders)} 个`} />
      </div>

      <GridTable grids={grids} available={d?.available ?? true} control={!!d?.control} busy={!!dialog} locked={!!d?.daily?.locked} selected={selected?.pair}
        onSelect={setPicked} onAction={setDialog} onCreate={() => setDialog({ kind: 'create' })} />

      {d?.available && <ScreenCard control={d.control} aiOn={!!ai.data?.configured} onUse={(pair, params) => setDialog({ kind: 'create', pair, params })} />}
      <AICard ai={ai.data} grids={grids} control={!!d?.control} refresh={ai.refresh} />

      <div className="grid gap-4 xl:grid-cols-3">
        <PriceCard grid={selected} />
        <Details grid={selected} />
        <EquityCard enabled={ready} />
        <DailyCard days={days.data === undefined ? undefined : days.data ?? []} />
      </div>
      <Trades trades={trades.data} grids={grids} />

      {dialog?.kind === 'create' && <CreateDialog testnet={!!d?.testnet} aiOn={!!ai.data?.configured} preset={dialog.pair ? { pair: dialog.pair, params: dialog.params } : undefined} onClose={close} onDone={done} />}
      {dialog && dialog.kind !== 'create' && (dialog.kind === 'edit'
        ? <EditDialog grid={dialog.grid} onClose={close} onDone={done} />
        : dialog.kind === 'direction' ? <DirectionDialog grid={dialog.grid} aiOn={!!ai.data?.configured} onClose={close} onDone={done} />
        : <StopDialog action={dialog} onClose={close} onDone={done} />)}
    </div>
  )
}
