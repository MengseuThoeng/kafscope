import { ChevronsUpDown, MoonStar, Search, Sun } from 'lucide-react'
import { useState } from 'react'
import { NavLink, Outlet, useNavigate } from 'react-router'
import { useShortcuts } from '@/lib/shortcuts'
import { toggleTheme, useTheme } from '@/lib/theme'
import { cn } from '@/lib/utils'
import { CommandPalette } from './command-palette'
import { Logo } from './logo'
import { navItems } from './nav'
import { ServerStatus } from './server-status'
import { Button } from './ui/button'
import { Kbd } from './ui/kbd'

export function AppShell() {
  const [searchOpen, setSearchOpen] = useState(false)
  const navigate = useNavigate()
  const theme = useTheme()

  useShortcuts({
    onSearch: () => setSearchOpen(true),
    goTo: Object.fromEntries(navItems.map(({ key, to }) => [key, () => void navigate(to)])),
  })

  return (
    <div className="flex h-dvh flex-col md:flex-row">
      <a
        href="#main"
        className="sr-only z-50 rounded-md bg-primary px-3 py-2 text-primary-foreground focus:not-sr-only focus:fixed focus:top-2 focus:left-2"
      >
        Skip to content
      </a>

      <aside className="flex shrink-0 flex-col gap-3 border-b bg-sidebar p-3 md:w-60 md:border-r md:border-b-0">
        <div className="flex items-center gap-2 px-1.5">
          <Logo className="size-5" />
          <span className="text-base font-semibold tracking-tight">Kafscope</span>
          <Button
            variant="ghost"
            size="icon"
            className="ml-auto"
            onClick={toggleTheme}
            aria-label={theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
          >
            {theme === 'dark' ? <Sun /> : <MoonStar />}
          </Button>
        </div>

        <div className="flex gap-2 md:flex-col">
          {/* Becomes the cluster switcher in phase 1. */}
          <Button variant="outline" disabled className="flex-1 justify-between md:h-9 md:flex-none">
            No cluster
            <ChevronsUpDown />
          </Button>
          <Button
            variant="ghost"
            className="flex-1 justify-start px-2.5 md:flex-none"
            onClick={() => setSearchOpen(true)}
          >
            <Search />
            Search
            <Kbd className="ml-auto">/</Kbd>
          </Button>
        </div>

        <nav aria-label="Main" className="flex gap-0.5 md:flex-col">
          {navItems.map(({ to, label, icon: Icon }) => (
            <NavLink
              key={to}
              to={to}
              className={({ isActive }) =>
                cn(
                  'relative flex h-8 flex-1 items-center justify-center gap-2.5 rounded-md px-2.5 font-medium transition-colors md:flex-none md:justify-start',
                  isActive
                    ? 'bg-accent text-accent-foreground before:absolute before:inset-y-1.5 before:left-0 before:w-0.5 before:bg-ring'
                    : 'text-muted-foreground hover:bg-accent/60 hover:text-foreground',
                )
              }
            >
              <Icon className="size-4 max-sm:hidden" />
              {label}
            </NavLink>
          ))}
        </nav>

        <div className="mt-auto px-1.5 max-md:hidden">
          <ServerStatus />
        </div>
      </aside>

      <main id="main" tabIndex={-1} className="min-w-0 flex-1 overflow-y-auto outline-none">
        <Outlet />
      </main>

      <CommandPalette open={searchOpen} onOpenChange={setSearchOpen} />
    </div>
  )
}
