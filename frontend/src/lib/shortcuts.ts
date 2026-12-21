import { useEffect, useEffectEvent } from 'react'

const isTyping = (target: EventTarget | null) =>
  target instanceof HTMLElement &&
  (target.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName))

interface Shortcuts {
  /** Runs for `/` when the page has no search field, and always for Ctrl/Cmd+K. */
  onSearch: () => void
  /** Runs for `g` followed by one of these letters. */
  goTo: Record<string, () => void>
}

/** App-wide keys. A page takes over `/` by putting `data-page-search` on its search input. */
export function useShortcuts({ onSearch, goTo }: Shortcuts) {
  const search = useEffectEvent(onSearch)
  const go = useEffectEvent((key: string) => goTo[key]?.())

  useEffect(() => {
    let lastG = -Infinity

    const onKeyDown = (e: KeyboardEvent) => {
      const key = e.key.toLowerCase()
      if ((e.ctrlKey || e.metaKey) && !e.altKey && key === 'k') {
        e.preventDefault()
        search()
        return
      }
      if (e.ctrlKey || e.metaKey || e.altKey || isTyping(e.target)) return
      // An open dialog or menu owns the keyboard.
      if (document.querySelector('[role="dialog"], [role="alertdialog"], [role="menu"]')) return

      if (key === '/') {
        e.preventDefault()
        const field = document.querySelector<HTMLElement>('[data-page-search]')
        if (field) field.focus()
        else search()
        return
      }
      if (key === 'g') {
        lastG = e.timeStamp
        return
      }
      if (e.timeStamp - lastG < 1000) go(key)
      lastG = -Infinity
    }

    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [])
}
