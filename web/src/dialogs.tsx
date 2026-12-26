import { useState, type FormEvent } from 'react'
import { ApiError, api, usePoll, type Candidates, type Grid, type Params, type Plan, type Recommendation } from './api'
import { DIRECTION, coin, money } from './format'
import { ErrorText, Field, Modal, NumberField } from './ui'
import type { Action } from './GridTable'

/** Runs a request once at a time and keeps its error for display. */
function useAction() {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<ApiError>()
  const run = async (fn: () => Promise<void>) => {
    setBusy(true)
    setError(undefined)
    try { await fn() } catch (e) { setError(e instanceof ApiError ? e : new ApiError((e as Error).message, 0)) }
    setBusy(false)
  }
  return { busy, error, run, clear: () => setError(undefined) }
}

type Done = (message: string, warning?: boolean, pair?: string) => void

const fill = (p: Params) => ({ direction: p.direction, leverage: String(p.leverage), levels: String(p.levels), spacing: String(p.spacing_pct), loss: String(p.max_loss_pct) })

export function CreateDialog({ testnet, aiOn, preset, onClose, onDone }: {
  testnet: boolean; aiOn: boolean; preset?: { pair: string; params?: Params }; onClose: () => void; onDone: Done
}) {
  const { data, error: listError } = usePoll<Candidates>('/api/grids/candidates', 600_000)
  const list = data?.candidates ?? []
  const [form, setForm] = useState({
    pair: preset?.pair ?? '', direction: 'auto', margin: '100', leverage: '3', levels: '15', spacing: '1', loss: '15', ...(preset?.params && fill(preset.params)),
  })
  const [tip, setTip] = useState<Recommendation>()
  const [asking, setAsking] = useState<'market' | 'ai'>()
  const set = (k: keyof typeof form) => (v: string) => { setForm(f => ({ ...f, [k]: v })); if (k === 'pair') setTip(undefined); clear() }
  const { busy, error, run, clear } = useAction()
  const pair = form.pair || list[0]?.pair || ''
  const candidate = list.find(c => c.pair === pair)
  const need = candidate ? candidate.unit_usdt * (Math.floor(+form.levels / 2) * 2 + 1) / +form.leverage : 0
  const conflict = error?.status === 409
  const recommend = (source: 'market' | 'ai') => {
    setAsking(source)
    setTip(undefined)
    void run(async () => {
      try {
        const r = await api<Recommendation>('/api/grids/recommend', { pair, ai: source === 'ai' })
        setForm(f => ({ ...f, ...fill(r) }))
        setTip(r)
      } finally { setAsking(undefined) }
    })
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    void run(async () => {
      await api('/api/grids/start', {
        pair, direction: form.direction, margin_usdt: +form.margin, leverage: +form.leverage,
        levels: +form.levels, spacing_pct: +form.spacing, max_loss_pct: +form.loss, adopt: conflict,
      })
      onDone(`${pair} 网格已启动`, false, pair)
    })
  }
  return (
    <Modal title="新建网格" onClose={onClose}>
      <form onSubmit={submit} className="grid grid-cols-2 gap-3">
        <Field label="交易对（市值前 10）">
          <select className="field text-sm" required disabled={!!asking} value={pair} onChange={e => set('pair')(e.target.value)}>
            {list.map((c, i) => <option key={c.pair} value={c.pair}>{i + 1}. {coin(c.pair)} {c.name}</option>)}
          </select>
        </Field>
        <Field label="方向">
          <select className="field text-sm" value={form.direction} onChange={e => set('direction')(e.target.value)}>
            {Object.entries(DIRECTION).map(([v, t]) => <option key={v} value={v}>{t}</option>)}
          </select>
        </Field>
        <div className="border-edge bg-base col-span-2 rounded-lg border p-3">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-dim mr-auto text-xs">推荐参数</span>
            <button type="button" className="btn px-2.5 py-1 text-xs" disabled={busy || !pair} onClick={() => recommend('market')}>{asking === 'market' ? '计算中' : '按行情推荐'}</button>
            {aiOn && <button type="button" className="btn px-2.5 py-1 text-xs" disabled={busy || !pair} onClick={() => recommend('ai')}>{asking === 'ai' ? 'AI 分析中' : 'AI 推荐'}</button>}
          </div>
          {asking === 'ai' && <p className="text-dim mt-2 text-xs">可能需要一两分钟，请不要关闭窗口。</p>}
          {tip && <div className="mt-2 space-y-1 text-xs leading-relaxed">
            <p>{tip.reasons.join('；')}</p>
            <p className="text-dim">已填入下方{tip.source === 'ai' ? '（AI 推荐）' : ''}，可以修改。一侧挂单全部成交后打到止损，约亏投入的 {tip.stop_loss_pct}%。</p>
            {tip.verdict === 'poor' && <p className="text-amber-300">这个币目前评分只有 {tip.score}，不建议开网格。</p>}
          </div>}
        </div>
        <NumberField label="投入（USDT）" min={1} step="any" value={form.margin} onChange={set('margin')} />
        <NumberField label="杠杆" min={1} max={20} step={1} value={form.leverage} onChange={set('leverage')} />
        <NumberField label="网格数量" min={4} max={50} step={1} value={form.levels} onChange={set('levels')} />
        <NumberField label="间距（%）" min={0.2} max={10} step="any" value={form.spacing} onChange={set('spacing')} />
        <NumberField label="亏损上限（投入的 %）" min={1} max={100} step="any" value={form.loss} onChange={set('loss')} />
        <div className="col-span-2 space-y-2">
          <p className="text-dim text-xs leading-relaxed">
            亏损达到 {money(+form.margin * +form.loss / 100)} USDT 时自动平仓。
            {need > 0 && Number.isFinite(need) && `按当前设置至少需要投入约 ${money(need)} USDT。`}
            {data && !data.live && '市值排名暂时获取不到，现在用的是内置列表。'}
          </p>
          {!testnet && <p className="text-xs text-amber-300">当前是实盘，启动后会用真实资金下单。</p>}
          <ErrorText>{listError && !list.length ? `交易对列表加载失败：${listError.message}` : error?.message}</ErrorText>
          <div className="flex justify-end gap-2 pt-1">
            <button type="button" className="btn" onClick={onClose}>取消</button>
            <button className="btn btn-primary" disabled={busy || !pair}>{busy && !asking ? '启动中' : conflict ? '接管仓位并启动' : '启动'}</button>
          </div>
        </div>
      </form>
    </Modal>
  )
}

export function EditDialog({ grid, onClose, onDone }: { grid: Grid; onClose: () => void; onDone: Done }) {
  const [margin, setMargin] = useState(String(grid.margin_usdt || Math.round(grid.stats?.capital ?? 0)))
  const [loss, setLoss] = useState(String(grid.max_loss_pct))
  const [plan, setPlan] = useState<Plan>()
  const [excess, setExcess] = useState<'keep' | 'reduce'>()
  const [reset, setReset] = useState(false)
  const { busy, error, run, clear } = useAction()
  const change = (set: (v: string) => void) => (v: string) => { set(v); setPlan(undefined); clear() }
  const undecided = !!plan && ((plan.excess > 0 && !excess) || (plan.loss_too_high && !reset))

  const submit = (e: FormEvent) => {
    e.preventDefault()
    const body = { pair: grid.pair, margin_usdt: +margin, max_loss_pct: +loss }
    void run(async () => {
      if (!plan) {
        const p = await api<Plan>('/api/grids/update', { ...body, preview: true })
        setExcess(undefined); setReset(false); setPlan(p)
        return
      }
      try {
        const p = await api<Plan>('/api/grids/update', { ...body, reduce: excess === 'reduce', reset_loss: reset, max_excess: plan.excess })
        onDone(p.warning || `${grid.pair} 已修改`, !!p.warning)
      } catch (err) { setPlan(undefined); throw err }
    })
  }
  const choice = 'flex items-start gap-2 text-[13px] leading-relaxed'
  return (
    <Modal title={`修改 ${grid.pair}`} onClose={onClose}>
      <form onSubmit={submit} className="space-y-4">
        <div className="grid grid-cols-2 gap-3">
          <NumberField label="投入（USDT）" min={1} step="any" value={margin} onChange={change(setMargin)} />
          <NumberField label="亏损上限（投入的 %）" min={1} max={100} step="any" value={loss} onChange={change(setLoss)} />
        </div>
        {plan && <>
          <dl className="border-edge bg-base grid grid-cols-[auto_1fr] gap-x-6 gap-y-1.5 rounded-lg border p-3 text-[13px] tabular-nums [&_dd]:text-right [&_dt]:text-dim">
            <dt>投入</dt><dd>{money(plan.old_margin)} → {money(plan.new_margin)} USDT</dd>
            <dt>每格数量</dt><dd>{plan.old_quantity} → {plan.new_quantity} 张</dd>
            <dt>仓位上限</dt><dd>{plan.max_position} 张</dd>
            <dt>已亏 / 新上限</dt><dd>{money(plan.loss)} / {money(plan.new_limit)} USDT</dd>
          </dl>
          <p className="text-dim text-xs">挂单价位不变，只换数量。</p>
          {plan.excess > 0 && <fieldset className="space-y-2">
            <legend className="mb-2 text-[13px] text-amber-300">当前持仓 {Math.abs(plan.position)} 张，比新上限多 {plan.excess} 张，怎么处理？</legend>
            <label className={choice}><input type="radio" name="excess" className="mt-1" checked={excess === 'keep'} onChange={() => setExcess('keep')} />保留仓位。只挂减仓方向的单，等网格把仓位慢慢降下来</label>
            <label className={choice}><input type="radio" name="excess" className="mt-1" checked={excess === 'reduce'} onChange={() => setExcess('reduce')} />立即减仓。按市价平掉多出的 {plan.excess} 张，浮动盈亏会变成实际盈亏</label>
          </fieldset>}
          {plan.loss_too_high && <div className="space-y-2">
            <p className="text-[13px] text-amber-300">已亏金额超过新上限，直接修改会马上平仓。</p>
            <label className={choice}><input type="checkbox" className="mt-1" checked={reset} onChange={e => setReset(e.target.checked)} />从现在重新计算亏损，之前亏的不再计入上限</label>
          </div>}
        </>}
        <ErrorText>{error?.message}</ErrorText>
        <div className="flex justify-end gap-2">
          <button type="button" className="btn" onClick={onClose}>取消</button>
          <button className="btn btn-primary" disabled={busy || undecided}>{busy ? '处理中' : plan ? '确认修改' : '预览'}</button>
        </div>
      </form>
    </Modal>
  )
}

const EFFECT: Record<string, string> = {
  auto: '按当前趋势选做多、做空或双向，之后随趋势切换。做多和做空互换时，可能会按市价平掉反向仓位。',
  both: '现价上下都挂单，已有仓位保留。',
  long: '只在现价下方挂买单，用卖单止盈。',
  short: '只在现价上方挂卖单，用买单止盈。',
}

export function DirectionDialog({ grid, aiOn, onClose, onDone }: { grid: Grid; aiOn: boolean; onClose: () => void; onDone: Done }) {
  const [direction, setDirection] = useState(grid.direction)
  const { busy, error, run, clear } = useAction()
  const conflict = error?.status === 409
  const submit = (e: FormEvent) => {
    e.preventDefault()
    void run(async () => {
      await api('/api/grids/direction', { pair: grid.pair, direction, close_opposite: conflict })
      onDone(`${grid.pair} 已改为${DIRECTION[direction]}`)
    })
  }
  return (
    <Modal title={`修改方向 ${grid.pair}`} onClose={onClose}>
      <form onSubmit={submit} className="space-y-4">
        <Field label="方向">
          <select className="field text-sm" disabled={busy} value={direction} onChange={e => { setDirection(e.target.value); clear() }}>
            {Object.entries(DIRECTION).map(([v, t]) => <option key={v} value={v}>{t}{v === grid.direction ? '（当前）' : ''}</option>)}
          </select>
        </Field>
        <p className="text-[13px] leading-relaxed">{EFFECT[direction]}{direction === 'auto' && (aiOn ? '趋势由 AI 判断，没有有效结果时用内置趋势判断。' : '趋势由信号文件或内置趋势判断决定。')}</p>
        <p className="text-dim text-xs">网格不用停止，盈亏和亏损上限会接着算。方向有变化时，挂单会撤掉重挂。</p>
        <ErrorText>{error?.message}</ErrorText>
        <div className="flex justify-end gap-2">
          <button type="button" className="btn" onClick={onClose}>取消</button>
          <button className={`btn ${conflict ? 'border-red-500 bg-red-600 text-white' : 'btn-primary'}`} disabled={busy || direction === grid.direction}>{busy ? '处理中' : conflict ? '平仓并切换' : '确认修改'}</button>
        </div>
      </form>
    </Modal>
  )
}

export function StopDialog({ action: { kind, grid }, onClose, onDone }: { action: Action; onClose: () => void; onDone: Done }) {
  const { busy, error, run } = useAction()
  const s = grid.stats
  const verb = kind === 'remove' ? '移除' : kind === 'close' ? '停止并平仓' : '停止'
  const text = kind === 'remove' ? '从列表移除这个网格。'
    : kind === 'close' ? '撤掉全部挂单，并按市价平掉全部仓位。'
    : `撤掉全部挂单。${!s?.inventory_size ? '当前没有仓位。' : s.exchange_stop ? '仓位会保留，由 OKX 上的止损单保护。' : '仓位会保留，但目前 OKX 上没有止损单保护它。'}`
  const submit = () => run(async () => {
    await api('/api/grids/stop', { pair: grid.pair, close_position: kind === 'close' })
    onDone(`${grid.pair} 已${kind === 'remove' ? '移除' : '停止'}`)
  })
  return (
    <Modal title={`${verb} ${grid.pair}？`} onClose={onClose}>
      <p className="leading-relaxed">{text}</p>
      {s && kind === 'close' && s.inventory_size !== 0 && <p className="text-dim mt-2 text-[13px]">当前持仓 {Math.abs(s.inventory_size)} 张，浮动盈亏 {money(s.unrealized)} USDT。</p>}
      <div className="mt-3"><ErrorText>{error?.message}</ErrorText></div>
      <div className="mt-4 flex justify-end gap-2">
        <button className="btn" onClick={onClose}>取消</button>
        <button disabled={busy} onClick={submit} className={`btn ${kind === 'close' ? 'border-red-500 bg-red-600 text-white' : 'btn-primary'}`}>{busy ? '处理中' : verb}</button>
      </div>
    </Modal>
  )
}
