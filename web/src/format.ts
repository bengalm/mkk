import type { Stats, Status } from './api'

export const DIRECTION: Record<string, string> = { auto: '自动判断', both: '双向', long: '做多', short: '做空' }

export const TREND: Record<string, string> = { long: '看多', short: '看空', neutral: '震荡' }

export const STATUS: Record<Status, { text: string; tone: string }> = {
  running: { text: '运行中', tone: 'text-cyan-300 bg-cyan-400/10 border-cyan-400/30' },
  paused: { text: '波动暂停', tone: 'text-amber-300 bg-amber-400/10 border-amber-400/30' },
  busy: { text: '处理中', tone: 'text-amber-300 bg-amber-400/10 border-amber-400/30' },
  closing: { text: '平仓重试中', tone: 'text-red-300 bg-red-400/10 border-red-400/30' },
  halted: { text: '已停止', tone: 'text-slate-300 bg-slate-400/10 border-slate-400/30' },
  error: { text: '启动失败，重试中', tone: 'text-red-300 bg-red-400/10 border-red-400/30' },
}

export const coin = (pair: string) => pair.split('-')[0]
export const money = (v: number, digits = 2) => v.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
/** Signed amount; tiny values count as zero, so there is no "-0.00". */
export const signed = (v: number, digits = 2) => {
  const zero = Math.abs(v) < 0.5 * 10 ** -digits
  return (zero ? '' : v > 0 ? '+' : '-') + money(zero ? 0 : Math.abs(v), digits)
}
export const tone = (v: number) => (v >= 0.005 ? 'text-gain-ink' : v <= -0.005 ? 'text-loss-ink' : 'text-ink')
export const price = (v: number | undefined, s?: Stats) => (v ? money(v, s?.price_decimals ?? 2) : '—')
const two = (n: number) => String(n).padStart(2, '0')
export const clock = (d: Date) => `${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}`
export const stamp = (d: Date) => `${two(d.getMonth() + 1)}-${two(d.getDate())} ${two(d.getHours())}:${two(d.getMinutes())}`
export const runtime = (h: number) => (h < 1 ? `${Math.round(h * 60)} 分钟` : h < 48 ? `${h.toFixed(1)} 小时` : `${(h / 24).toFixed(1)} 天`)
