import { Table } from '@/components/ui/table'
import { formatTime } from '@/lib/format'
import { cn } from '@/lib/utils'
import type { Message } from './api'
import { DataPreview } from './data-view'

export const idOf = (m: Message) => `${m.partition}/${m.offset}`

interface TableProps {
  /** Marks rows briefly as they appear. */
  highlightNew?: boolean
  messages: Message[]
  selected: number
  onSelect: (m: Message) => void
}

export function MessageTable({ messages, selected, onSelect, highlightNew }: TableProps) {
  const problem = messages.map((m) => m.value?.decoded?.problem ?? m.key?.decoded?.problem).find(Boolean)
  return (
    <>
    {problem && (
      <p className="mb-3 border-l-2 border-ring pl-3 leading-relaxed">Some messages could not be decoded. {problem}</p>
    )}
    <Table className="min-w-2xl table-fixed [&_td]:py-1.5">
      <thead>
        <tr>
          <th scope="col" className="w-49">
            Time
          </th>
          <th scope="col" className="w-20 text-right">
            Partition
          </th>
          <th scope="col" className="w-24 text-right">
            Offset
          </th>
          <th scope="col" className="w-1/6">
            Key
          </th>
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
            <td className="truncate">
              <DataPreview data={m.value} />
            </td>
          </tr>
        ))}
      </tbody>
    </Table>
    </>
  )
}
