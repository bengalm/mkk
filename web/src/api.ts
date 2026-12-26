import { useCallback, useEffect, useRef, useState } from 'react'

export interface Stats {
  pair: string; effective_dir: string; stop_loss: number; atr: number; active_orders: number
  profit: number; pnl: number; unrealized: number; loss: number; loss_limit: number; capital: number
  max_position: number; trades: number; rebuilds: number; runtime_hours: number; spacing_pct: number
  equity: number; inventory_size: number; entry_price: number; last_price: number; quantity: number
  exchange_stop: boolean; grid_prices: number[] | null; price_decimals: number
  ai_signal: boolean; ai_direction: string; ai_confidence: number
}
export interface Settings {
  pair: string; direction: string; margin_usdt: number; leverage: number
  spacing_pct: number; levels: number; max_loss_pct: number
}
export type Status = 'running' | 'paused' | 'busy' | 'closing' | 'halted' | 'error'
export interface Grid extends Settings { status: Status; error?: string; stats?: Stats }
export interface Grids { available: boolean; control: boolean; testnet?: boolean; daily?: Daily; grids: Grid[] }
export interface Daily { pnl: number; limit: number; locked: boolean }
export interface Candidate { pair: string; name: string; price: number; market_cap: number; unit_usdt: number }
export interface Candidates { candidates: Candidate[] | null; live: boolean }
export interface Trade { id: string; pair: string; side: 'buy' | 'sell'; price: number; amount: number; pnl: number; fee: number; timestamp: string }
export interface Day { date: string; trades: number; wins: number; closes: number; net_pnl: number; total_pnl: number; fees: number }
export interface EquityPoint { t: number; equity: number }
export interface Candle { timestamp: string; open: number; high: number; low: number; close: number }
export interface Plan {
  old_margin: number; new_margin: number; old_quantity: number; new_quantity: number; position: number
  max_position: number; excess: number; loss: number; new_limit: number; loss_too_high: boolean; warning?: string
}

export interface Advice {
  pair: string; fresh: boolean; next: string | null; busy: boolean; error?: string
  signal: { direction: string; confidence: number; reason: string; timestamp: string } | null
}
export interface AIState { configured: boolean; model?: string; interval_min: number; pairs: Advice[] }

export interface Params { direction: string; spacing_pct: number; levels: number; leverage: number; max_loss_pct: number; stop_loss_pct: number }
export interface Recommendation extends Params { source: 'market' | 'ai'; reasons: string[]; verdict: Verdict; score: number }
export type Verdict = 'good' | 'fair' | 'poor'
export interface Cluster { center: number; notional_musd: number; dist: number }
export interface ScreenRow {
  pair: string; running: boolean; error?: string
  score?: number; verdict?: Verdict; reasons?: string[] | null; params?: Params
  daily_range?: number; funding?: number | null; long_liq?: Cluster | null; short_liq?: Cluster | null
}
export interface Screening { at: string | null; busy: boolean; rows: ScreenRow[]; hub: boolean; hub_error?: string }

export class ApiError extends Error {
  constructor(message: string, readonly status: number) { super(message) }
}

const KEY = 'mkk_token'
export const token = {
  get: () => localStorage.getItem(KEY) ?? '',
  set: (v: string) => (v ? localStorage.setItem(KEY, v) : localStorage.removeItem(KEY)),
}

export async function api<T>(path: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = {}
  if (token.get()) headers.Authorization = `Bearer ${token.get()}`
  if (body) headers['Content-Type'] = 'application/json'
  const r = await fetch(path, body ? { method: 'POST', headers, body: JSON.stringify(body) } : { headers })
  const data = await r.json().catch(() => null)
  if (!r.ok) throw new ApiError(data?.error ?? `HTTP ${r.status}`, r.status)
  return data as T
}

/** Polls path; keeps the last data while refetching. A null path pauses it. */
export function usePoll<T>(path: string | null, interval: number) {
  const [state, setState] = useState<{ path: string | null; data?: T; error?: ApiError; at?: Date }>({ path })
  const run = useRef<() => Promise<void>>(async () => {})
  useEffect(() => {
    if (!path) return
    let live = true
    let timer: number | undefined
    let latest = 0
    run.current = async () => {
      window.clearTimeout(timer)
      const mine = ++latest
      try {
        const data = await api<T>(path)
        if (live && mine === latest) setState({ path, data, at: new Date() })
      } catch (e) {
        const error = e instanceof ApiError ? e : new ApiError((e as Error).message, 0)
        if (live && mine === latest) setState(s => ({ ...s, path, data: s.path === path ? s.data : undefined, error }))
      }
      if (live && mine === latest) timer = window.setTimeout(() => void run.current(), interval)
    }
    void run.current()
    return () => { live = false; window.clearTimeout(timer) }
  }, [path, interval])
  const refresh = useCallback(() => run.current(), [])
  // Data of another path must not be shown under this one
  return state.path === path ? { ...state, refresh } : { data: undefined, error: undefined, at: undefined, refresh }
}
