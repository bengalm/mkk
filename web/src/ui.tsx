import { useEffect, useRef, type ReactNode } from 'react'

export function Card({ title, note, actions, className = '', children }: {
  title: string; note?: ReactNode; actions?: ReactNode; className?: string; children: ReactNode
}) {
  return (
    <section className={`card flex min-w-0 flex-col p-4 ${className}`}>
      <header className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <h2 className="text-[15px] font-semibold text-white">{title}</h2>
        {note && <span className="text-dim text-xs">{note}</span>}
        {actions && <div className="ml-auto">{actions}</div>}
      </header>
      {children && <div className="mt-3 flex min-w-0 flex-1 flex-col">{children}</div>}
    </section>
  )
}

export function Segmented<T extends string>({ label, value, options, onChange }: {
  label: string; value: T; options: readonly (readonly [T, string])[]; onChange: (v: T) => void
}) {
  return (
    <div role="group" aria-label={label} className="border-edge bg-base flex rounded-lg border p-0.5">
      {options.map(([v, text]) => (
        <button key={v} aria-pressed={v === value} onClick={() => onChange(v)}
          className={`rounded-md px-2.5 py-1 text-xs ${v === value ? 'bg-cyan-400/15 text-cyan-300' : 'text-dim hover:text-ink'}`}>
          {text}
        </button>
      ))}
    </div>
  )
}

export function Empty({ children }: { children: ReactNode }) {
  return <div className="text-dim flex h-full min-h-32 flex-1 items-center justify-center px-4 text-center">{children}</div>
}

/** Modal built on <dialog>: focus stays inside and Escape closes it. */
export function Modal({ title, onClose, children }: { title: string; onClose: () => void; children: ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => { if (!ref.current?.open) ref.current?.showModal() }, [])
  return (
    <dialog ref={ref} onClose={onClose} aria-label={title}
      className="card text-ink m-auto w-[min(480px,calc(100vw-32px))] p-5">
      <h2 className="mb-4 text-base font-semibold text-white">{title}</h2>
      {children}
    </dialog>
  )
}

export function Field({ label, children }: { label: string; children: ReactNode }) {
  return <label className="text-dim block text-xs">{label}{children}</label>
}

export function NumberField({ label, value, onChange, ...rest }: {
  label: string; value: string; onChange: (v: string) => void; min: number; max?: number; step?: number | 'any'
}) {
  return (
    <Field label={label}>
      <input type="number" required className="field text-sm" value={value} onChange={e => onChange(e.target.value)} {...rest} />
    </Field>
  )
}

export function ErrorText({ children }: { children?: ReactNode }) {
  return children ? <p role="alert" className="text-loss-ink text-[13px] leading-relaxed">{children}</p> : null
}
