import { useState } from 'react'
import { api, usePoll, type Cluster, type Params, type Screening } from './api'
import { DIRECTION, clock, coin, signed, stamp } from './format'
import { Card, Empty, ErrorText } from './ui'

const VERDICT = {
  good: { text: '适合', tone: 'text-cyan-300 bg-cyan-400/10 border-cyan-400/30' },
  fair: { text: '一般', tone: 'text-amber-300 bg-amber-400/10 border-amber-400/30' },
  poor: { text: '不建议', tone: 'text-red-300 bg-red-400/10 border-red-400/30' },
}

const FOLDED = 'mkk_screen_folded'

export const describe = (p: Params) => `${DIRECTION[p.direction]}，间距 ${p.spacing_pct}%，${p.levels} 格，${p.leverage} 倍`

const zone = (c: Cluster | null | undefined, sign: string) => (c ? `${sign}${(c.dist * 100).toFixed(1)}%` : '—')

export function ScreenCard({ control, aiOn, onUse }: { control: boolean; aiOn: boolean; onUse: (pair: string, params?: Params) => void }) {
  const { data, error: loadError, refresh } = usePoll<Screening>('/api/screen', 60_000)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [open, setOpen] = useState(() => localStorage.getItem(FOLDED) !== '1')
  const toggle = (show: boolean) => { setOpen(show); localStorage.setItem(FOLDED, show ? '0' : '1') }
  const run = async () => {
    toggle(true)
    setBusy(true)
    setError('')
    try { await api('/api/screen', {}) } catch (e) { setError((e as Error).message) }
    await refresh()
    setBusy(false)
  }
  const working = busy || !!data?.busy
  const rows = data?.rows ?? []
  const best = rows.filter(r => r.verdict === 'good').slice(0, 3).map(r => `${coin(r.pair)} ${r.score}`).join('、')
  const at = data?.at ? new Date(data.at) : undefined
  return (
    <Card title="选币评分" note={at && `${at.toDateString() === new Date().toDateString() ? clock(at) : stamp(at)} 的结果${open ? '' : best ? `，适合：${best}` : '，没有适合的币'}`}
      actions={<div className="flex gap-2">
        {control && <button className="btn text-xs" disabled={working} onClick={() => void run()}>{working ? '评分中' : rows.length ? '重新评分' : '开始评分'}</button>}
        <button className="btn text-xs" aria-expanded={open} onClick={() => toggle(!open)}>{open ? '收起' : '展开'}</button>
      </div>}>
      {open && <>
      {(error || loadError) && <div className="mb-2"><ErrorText>{error || loadError?.message}</ErrorText></div>}
      {data?.hub_error && <p className="mb-2 text-xs text-amber-300">{data.hub_error}</p>}
      {!rows.length ? <Empty>{working ? '正在分析市值前 10 的币，大约需要几秒到一分钟' : control ? '点「开始评分」，看市值前 10 里哪些币现在适合开网格' : '还没有评分结果'}</Empty> : (
        <div className={`-mx-4 overflow-x-auto ${working ? 'opacity-50' : ''}`}>
          <table className="w-full text-[13px] tabular-nums [&_td]:px-3 [&_td]:py-2.5 [&_td:first-child]:pl-4 [&_th]:px-3 [&_th]:py-2 [&_th]:font-medium [&_th]:whitespace-nowrap [&_th:first-child]:pl-4">
            <thead className="border-edge text-dim border-b text-left text-xs">
              <tr><th>交易对</th><th>评分</th><th>原因</th><th className="text-right">日均波动</th><th className="text-right">资金费率</th>
                {data?.hub && <th className="text-right">清算区 下 / 上</th>}<th>推荐参数</th>{control && <th>操作</th>}</tr>
            </thead>
            <tbody>
              {rows.map(r => {
                const v = r.verdict && VERDICT[r.verdict]
                return (
                  <tr key={r.pair} className="border-edge/60 border-b last:border-0 hover:bg-white/2">
                    <td className="whitespace-nowrap"><span className="font-semibold text-white">{coin(r.pair)}</span></td>
                    {!v || !r.params ? <td colSpan={data?.hub ? 6 : 5}><span className="text-loss-ink">{r.error}</span></td> : <>
                      <td className="whitespace-nowrap"><span className="mr-2 inline-block w-6 text-right text-white">{r.score}</span><span className={`rounded-full border px-2 py-0.5 text-xs ${v.tone}`}>{v.text}</span></td>
                      <td className="min-w-64 leading-relaxed">{r.reasons?.join('；')}</td>
                      <td className="text-right">{r.daily_range?.toFixed(1)}%</td>
                      <td className="text-right">{r.funding == null ? '—' : `${signed(r.funding * 100, 3)}%`}</td>
                      {data?.hub && <td className="text-right whitespace-nowrap">{zone(r.long_liq, '-')} / {zone(r.short_liq, '+')}</td>}
                      <td className="whitespace-nowrap">{describe(r.params)}</td>
                    </>}
                    {control && <td>{r.running ? <span className="text-dim text-xs whitespace-nowrap">已有网格</span>
                      : r.params && <button className="btn px-2.5 py-1 text-xs" onClick={() => onUse(r.pair, r.params)}>用此参数新建</button>}</td>}
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
      {rows.length > 0 && <p className="text-dim mt-3 text-xs leading-relaxed">
        评分只看近 7 天行情，不预测涨跌，高分也可能亏损。{data?.hub && '清算区是 datahub 的模型估算。'}{aiOn && control && '新建时还可以让 AI 再给一次参数。'}
      </p>}
      </>}
    </Card>
  )
}
