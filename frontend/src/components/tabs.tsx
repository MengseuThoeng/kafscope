import { Link } from 'react-router'
import { cn } from '@/lib/utils'

/** Tabs are links, so that the address keeps the open tab. */
export function Tabs({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <nav aria-label={label} className="mb-4 flex gap-5 border-b">
      {children}
    </nav>
  )
}

export const Tab = ({ to, label, active }: { to: string; label: string; active: boolean }) => (
  <Link
    to={to}
    replace
    aria-current={active ? 'page' : undefined}
    className={cn(
      '-mb-px border-b-2 pb-2 font-medium',
      active ? 'border-foreground' : 'border-transparent text-muted-foreground hover:text-foreground',
    )}
  >
    {label}
  </Link>
)
