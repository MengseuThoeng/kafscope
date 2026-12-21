import { useSyncExternalStore } from 'react'

type Theme = 'dark' | 'light'

const listeners = new Set<() => void>()

const current = (): Theme => (document.documentElement.classList.contains('dark') ? 'dark' : 'light')

function subscribe(listener: () => void) {
  listeners.add(listener)
  return () => listeners.delete(listener)
}

export function toggleTheme() {
  const next: Theme = current() === 'dark' ? 'light' : 'dark'
  document.documentElement.classList.toggle('dark', next === 'dark')
  try {
    // index.html reads the same key before the first paint.
    localStorage.setItem('kafscope-theme', next)
  } catch {
    // Storage can be blocked. The choice then lasts until reload.
  }
  listeners.forEach((l) => l())
}

export const useTheme = () => useSyncExternalStore(subscribe, current)
