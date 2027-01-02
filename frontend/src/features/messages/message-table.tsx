import { useEffect, useRef } from 'react'
import { Table } from '@/components/ui/table'
import { formatTime } from '@/lib/format'
import { cn } from '@/lib/utils'
import type { Failure, Message } from './api'
import { ValuePreview } from './change-view'
import { DataPreview } from './data-view'

export const idOf = (m: Message) => `${m.partition}/${m.offset}`

/** `java.io.IOException` is "IOException". */
export const shortClass = (name: string) => name.split('.').at(-1)!

interface Checked {
  ids: ReadonlySet<string>
  /** Messages that were sent back since the page was opened. */
  sent: ReadonlySet<string>
  onChange: (ids: Set<string>) => void
}

interface TableProps {
  /** Marks rows briefly as they appear. */
  highlightNew?: boolean
  messages: Message[]
  selected: number
  onSelect: (m: Message) => void
  /** Adds checkboxes. */
  checked?: Checked
}

export function MessageTable({ messages, selected, onSelect, highlightNew, checked }: TableProps) {
  const problem = messages.map((m) => m.value?.decoded?.problem ?? m.key?.decoded?.problem).find(Boolean)
  const failures = !!checked || messages.some((m) => m.failure)
  const toggle = (id: string) => {
    const ids = new Set(checked?.ids)
    if (!ids.delete(id)) ids.add(id)
    checked?.onChange(ids)
  }
  return (
    <>
      {problem && (
        <p className="mb-3 border-l-2 border-ring pl-3 leading-relaxed">Some messages could not be decoded. {problem}</p>
      )}
      <Table className={cn('table-fixed [&_td]:py-1.5', failures ? 'min-w-4xl' : 'min-w-2xl')}>
        <thead>
          <tr>
            {checked && (
              <th scope="col" className="w-9">
                <CheckAll messages={messages} checked={checked} />
              </th>
            )}
            <th scope="col" className="w-49">
              Time
            </th>
            <th scope="col" className="w-20 text-right">
              Partition
            </th>
            <th scope="col" className="w-24 text-right">
              Offset
            </th>
            <th scope="col" className={failures ? 'w-1/8' : 'w-1/6'}>
              Key
            </th>
            {failures && (
              <th scope="col" className="w-1/4">
                Error
              </th>
            )}
            <th scope="col">Value</th>
          </tr>
        </thead>
        <tbody>
          {messages.map((m, i) => (
            <tr
              key={idOf(m)}
              className={cn(
                'cursor-pointer',
                highlightNew && 'motion-safe:animate-arrive',
                i === selected && 'bg-accent hover:bg-accent',
              )}
              onClick={() => onSelect(m)}
            >
              {checked && (
                // The whole cell checks the box, so that a near miss does not open the message.
                <td
                  onClick={(e) => {
                    e.stopPropagation()
                    if (e.target === e.currentTarget) toggle(idOf(m))
                  }}
                >
                  <input
                    type="checkbox"
                    aria-label={`Select message at partition ${m.partition}, offset ${m.offset}`}
                    className="block size-4 translate-y-0.5 accent-primary"
                    checked={checked.ids.has(idOf(m))}
                    onChange={() => toggle(idOf(m))}
                  />
                </td>
              )}
              <td className="whitespace-nowrap">
                {/* The button makes the row work with the keyboard. */}
                <button
                  type="button"
                  aria-label={`Open message at partition ${m.partition}, offset ${m.offset}`}
                  aria-pressed={i === selected}
                  className="tabular-nums"
                >
                  {formatTime(m.timestamp)}
                </button>
              </td>
              <td className="text-right tabular-nums">{m.partition}</td>
              <td className="text-right font-mono text-[13px]">{m.offset}</td>
              <td className="truncate">
                <DataPreview data={m.key} />
              </td>
              {failures && (
                <td className="truncate">
                  {checked?.sent.has(idOf(m)) && <span className="mr-2 text-success">Sent back</span>}
                  <ErrorPreview failure={m.failure} />
                </td>
              )}
              <td className="truncate">
                <ValuePreview data={m.value} />
              </td>
            </tr>
          ))}
        </tbody>
      </Table>
    </>
  )
}

function ErrorPreview({ failure }: { failure?: Failure }) {
  const text = failure?.error || (failure?.exception && shortClass(failure.exception))
  if (!text) return <span className="text-muted-foreground">Not given</span>
  return <span title={text}>{text}</span>
}

function CheckAll({ messages, checked }: { messages: Message[]; checked: Checked }) {
  const box = useRef<HTMLInputElement>(null)
  const all = messages.every((m) => checked.ids.has(idOf(m)))
  const some = !all && checked.ids.size > 0
  useEffect(() => {
    if (box.current) box.current.indeterminate = some
  }, [some])
  return (
    <input
      ref={box}
      type="checkbox"
      aria-label="Select all loaded messages"
      className="block size-4 accent-primary"
      checked={all}
      onChange={() => checked.onChange(new Set(all ? [] : messages.map(idOf)))}
    />
  )
}
