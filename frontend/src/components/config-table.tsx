import { Fragment, useState } from 'react'
import type { Config } from '@/features/brokers/api'
import { formatNumber } from '@/lib/format'
import { cn } from '@/lib/utils'
import { Checkbox, Input } from './ui/field'
import { Table } from './ui/table'

const sources: Record<Config['source'], string> = {
  default: 'Default',
  static: 'Broker config file',
  dynamic_broker: 'Set on this broker',
  dynamic_cluster: 'Set for all brokers',
  topic: 'Set on this topic',
  other: 'Other',
}

/** Lets a long name wrap after a dot instead of inside a word. */
const withBreaks = (name: string) =>
  name.split(/(?<=\.)/).map((part, i) => (
    <Fragment key={i}>
      {i > 0 && <wbr />}
      {part}
    </Fragment>
  ))

/** Settings of a broker, with search by name or value. */
export function ConfigTable({ configs }: { configs: Config[] }) {
  const [search, setSearch] = useState('')
  const [changedOnly, setChangedOnly] = useState(false)

  const text = search.trim().toLowerCase()
  const shown = configs.filter(
    (c) =>
      (!changedOnly || c.source !== 'default') &&
      (c.name.includes(text) || (c.value ?? '').toLowerCase().includes(text)),
  )

  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <Input
          data-page-search
          type="search"
          aria-label="Search settings"
          placeholder="Search by name or value"
          className="max-w-xs"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <Checkbox
          label="Only settings changed from the default"
          checked={changedOnly}
          onChange={(e) => setChangedOnly(e.target.checked)}
        />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {formatNumber(shown.length)} of {formatNumber(configs.length)}
        </p>
      </div>
      {shown.length === 0 ? (
        <p className="text-muted-foreground">No setting matches.</p>
      ) : (
        <Table className="min-w-2xl table-fixed">
          <thead>
            <tr>
              <th scope="col" className="w-2/5">
                Name
              </th>
              <th scope="col">Value</th>
              <th scope="col" className="w-44">
                Source
              </th>
            </tr>
          </thead>
          <tbody>
            {shown.map((c) => (
              <tr key={c.name}>
                <td className="font-mono text-[13px] break-words">{withBreaks(c.name)}</td>
                <td className="font-mono text-[13px] break-words">
                  {c.value || (
                    <span className="font-sans text-sm text-muted-foreground">
                      {c.sensitive ? 'Hidden by Kafka' : c.value === '' ? 'Empty' : 'Not set'}
                    </span>
                  )}
                </td>
                <td className={cn(c.source === 'default' && 'text-muted-foreground')}>{sources[c.source]}</td>
              </tr>
            ))}
          </tbody>
        </Table>
      )}
    </>
  )
}
