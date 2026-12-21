import type { ReactNode } from 'react'

/** Title bar and body shared by every page. `actions` sits on the right of the title. */
export function Page({ title, actions, children }: { title: string; actions?: ReactNode; children: ReactNode }) {
  return (
    <>
      <title>{`${title} – Kafscope`}</title>
      <header className="sticky top-0 z-10 flex h-14 items-center gap-3 border-b bg-background px-5">
        <h1 className="text-base font-semibold">{title}</h1>
        {actions && <div className="ml-auto flex items-center gap-2">{actions}</div>}
      </header>
      <div className="p-5">{children}</div>
    </>
  )
}

export function EmptyState({ title, action, children }: { title: string; action?: ReactNode; children: ReactNode }) {
  return (
    <div className="max-w-[60ch] py-2">
      <h2 className="text-lg font-semibold tracking-tight">{title}</h2>
      <p className="mt-1.5 leading-relaxed text-muted-foreground">{children}</p>
      {action && <div className="mt-4 flex gap-2">{action}</div>}
    </div>
  )
}
