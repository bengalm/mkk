import type { Grid } from './api'
import { DIRECTION, STATUS, coin, price, signed, tone } from './format'
import { Card, Empty } from './ui'

export type Action = { kind: 'edit' | 'direction' | 'keep' | 'close' | 'remove'; grid: Grid }

/** Share of the loss limit already used; severity also shows as text beside it. */
function LossMeter({ loss, limit }: { loss: number; limit: number }) {
  const used = limit > 0 ? Math.min(1, loss / limit) : 0
  const color = used >= 0.8 ? 'bg-red-500' : used >= 0.5 ? 'bg-amber-400' : 'bg-cyan-400'
  return (
    <div className="w-32">
      <div className="mb-1 flex justify-between text-xs tabular-nums"><span>{loss.toFixed(2)}</span><span className="text-dim">/ {limit.toFixed(2)}</span></div>
      <div role="meter" aria-label="亏损占上限" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(used * 100)} className="bg-edge h-1.5 rounded-full">
        <div className={`h-full rounded-full ${color}`} style={{ width: `${used * 100}%` }} />
      </div>
    </div>
  )
}

export function GridTable({ grids, available, control, busy, locked, selected, onSelect, onAction, onCreate }: {
  grids: Grid[]; available: boolean; control: boolean; busy: boolean; locked: boolean; selected?: string
  onSelect: (pair: string) => void; onAction: (a: Action) => void; onCreate: () => void
}) {
  return (
    <Card title="网格策略" note={available ? `${grids.length} 个${grids.length > 1 ? '，点一行查看它的走势和详情' : ''}` : undefined}
      actions={control && <button className="btn btn-primary" disabled={busy || locked} title={locked ? '今天的亏损达到上限，明天才能新建' : undefined} onClick={onCreate}>新建网格</button>}>
      {!grids.length ? (
        <Empty>{available ? '还没有网格' : '没有网格在运行。用 mkk trade grid 启动程序后，这里会显示网格。'}</Empty>
      ) : (
        <div className="-mx-4 overflow-x-auto">
          <table className="w-full text-[13px] whitespace-nowrap tabular-nums [&_td]:px-3 [&_td]:py-2.5 [&_td:first-child]:pl-4 [&_th]:px-3 [&_th]:py-2 [&_th]:font-medium [&_th:first-child]:pl-4">
            <thead className="border-edge text-dim border-b text-xs">
              <tr className="text-right">
                <th className="text-left">交易对</th><th className="text-left">状态</th><th className="text-left">模式 / 当前方向</th><th>现价</th><th>持仓（张）</th>
                <th>盈亏（含浮动）</th><th className="text-left">亏损 / 上限（USDT）</th><th>止损价</th><th>成交</th><th>挂单</th><th>投入（USDT）</th>
                {control && <th className="text-left">操作</th>}
              </tr>
            </thead>
            <tbody>
              {grids.map(g => {
                const s = g.stats, st = STATUS[g.status], idle = g.status === 'halted' || g.status === 'error'
                const act = (kind: Action['kind'], text: string, cls = '') => (
                  <button className={`btn px-2.5 py-1 text-xs ${cls}`} disabled={busy || g.status === 'busy'} onClick={e => { e.stopPropagation(); onAction({ kind, grid: g }) }}>{text}</button>
                )
                return (
                  <tr key={g.pair} onClick={() => onSelect(g.pair)} className={`border-edge/60 cursor-pointer border-b text-right last:border-0 ${g.pair === selected ? 'bg-cyan-400/5' : 'hover:bg-white/2'}`}>
                    <td className="text-left">
                      <button aria-pressed={g.pair === selected} onClick={() => onSelect(g.pair)} className="group text-left">
                        <span className={`font-semibold group-hover:text-cyan-300 ${g.pair === selected ? 'text-cyan-300' : 'text-white'}`}>{coin(g.pair)}</span>
                        <span className="text-dim ml-1 text-xs">USDT 永续</span>
                      </button>
                    </td>
                    <td className="text-left"><span className={`rounded-full border px-2 py-0.5 text-xs ${st.tone}`}>{st.text}</span></td>
                    {s ? <>
                      <td className="text-left">
                        <span className={`mr-1.5 rounded border px-1.5 py-0.5 text-xs ${g.direction === 'auto' ? 'border-cyan-400/30 text-cyan-300' : 'border-edge text-dim'}`}>{g.direction === 'auto' ? '自动' : '固定'}</span>
                        {DIRECTION[s.effective_dir] ?? '—'}
                      </td>
                      <td>{price(s.last_price, s)}</td>
                      <td>{s.inventory_size ? `${s.inventory_size > 0 ? '多' : '空'} ${Math.abs(s.inventory_size)}` : '无'}</td>
                      <td className={tone(s.pnl)}>{signed(s.pnl)}</td>
                      <td className="text-left"><LossMeter loss={s.loss} limit={s.loss_limit} /></td>
                      <td>{price(s.stop_loss, s)}</td><td>{s.trades}</td><td>{s.active_orders}</td>
                      <td>{g.margin_usdt || `约 ${s.capital.toFixed(0)}`} <span className="text-dim">× {g.leverage}</span></td>
                    </> : <td colSpan={9} className="text-loss-ink max-w-md text-left whitespace-normal">{g.error}</td>}
                    {control && (
                      <td><div className="flex gap-1.5">
                        {idle ? act('remove', '移除') : <>
                          {g.status !== 'closing' && s && act('edit', '改金额')}
                          {g.status !== 'closing' && s && act('direction', '改方向')}
                          {g.status !== 'closing' && act('keep', '停止')}
                          {act('close', '停止并平仓', 'text-loss-ink')}
                        </>}
                      </div></td>
                    )}
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  )
}
