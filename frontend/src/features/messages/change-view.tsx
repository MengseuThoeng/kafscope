import { useMemo, useState } from 'react'
import { Button } from '@/components/ui/button'
import { plural } from '@/lib/format'
import { cn } from '@/lib/utils'
import type { Data } from './api'
import { changedFields, isNotSent, readChange, type Change } from './change'
import { DataPreview } from './data-view'

const words: Record<Change['kind'], { label: string; className: string }> = {
  insert: { label: 'Insert', className: 'text-success' },
  snapshot: { label: 'Snapshot', className: 'text-muted-foreground' },
  update: { label: 'Update', className: 'text-ring' },
  delete: { label: 'Delete', className: 'text-destructive' },
  truncate: { label: 'Truncate', className: 'text-destructive' },
}

/** One line for a table cell: what a change event did to its row, or the start of any other value. */
export function ValuePreview({ data }: { data: Data | null }) {
  const change = useMemo(() => readChange(data), [data])
  if (!change) return <DataPreview data={data} />
  const { label, className } = words[change.kind]
  return (
    <>
      <span className={cn('mr-1 font-medium', className)}>{label}</span>{' '}
      <span className="font-mono text-[13px]">{summary(change).slice(0, 300)}</span>
    </>
  )
}

function summary(change: Change): string {
  const fields = changedFields(change)
  if (change.kind === 'update' && change.before) {
    const changed = fields.filter((f) => f.changed)
    if (changed.length > 0) return changed.map((f) => `${f.name}: ${f.before ?? 'none'} → ${f.after ?? 'none'}`).join(', ')
  }
  return fields.map((f) => `${f.name}: ${f.after ?? f.before}`).join(', ')
}

/** What a change event did to its row, field by field. Shows nothing for other messages. */
export function ChangeView({ data }: { data: Data | null }) {
  const change = useMemo(() => readChange(data), [data])
  const [all, setAll] = useState(false)
  if (!change) return null
  const { kind, before, after, table, database } = change
  const fields = changedFields(change)
  const compares = kind === 'update' && !!before
  const shown = compares && !all ? fields.filter((f) => f.changed) : fields
  const same = fields.filter((f) => !f.changed).length
  const note = explain(change, fields.some((f) => f.changed))

  return (
    <section>
      <div className="mb-1.5 flex h-8 items-center gap-2">
        <h3 className="font-medium">Change</h3>
        <span className={cn('font-medium', words[kind].className)}>{words[kind].label}</span>
        {table && <span className="truncate font-mono text-[13px] text-muted-foreground">{table}</span>}
        {compares && same > 0 && (
          <Button variant="ghost" className="ml-auto" aria-pressed={all} onClick={() => setAll(!all)}>
            {all ? 'Only changes' : `Show ${plural(same, 'unchanged field')}`}
          </Button>
        )}
      </div>
      {note && <p className="mb-2 border-l-2 border-ring pl-3 leading-relaxed">{note}</p>}
      {shown.length > 0 && (
        <div className="overflow-hidden rounded-md border bg-background">
          <table className="w-full table-fixed text-left [&_td]:px-3 [&_td]:py-1.5 [&_td]:align-top [&_th]:px-3 [&_th]:py-1.5">
            <thead className="border-b text-xs text-muted-foreground">
              <tr>
                <th scope="col" className="w-1/3 font-normal">
                  Field
                </th>
                {compares ? (
                  <>
                    <th scope="col" className="font-normal">
                      Before
                    </th>
                    <th scope="col" className="font-normal">
                      After
                    </th>
                  </>
                ) : (
                  <th scope="col" className="font-normal">
                    {after ? 'Value' : 'Value before'}
                  </th>
                )}
              </tr>
            </thead>
            <tbody className="font-mono text-[13px]">
              {shown.map((f) => (
                <tr key={f.name}>
                  <td className="wrap-anywhere text-muted-foreground">{f.name}</td>
                  {compares ? (
                    <>
                      <Value value={f.before} className={f.changed ? 'bg-destructive/12' : undefined} />
                      <Value value={f.after} className={f.changed ? 'bg-success/12' : undefined} />
                    </>
                  ) : (
                    <Value value={after ? f.after : f.before} />
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {kind === 'truncate' && <p className="text-muted-foreground">All rows of the table were removed.</p>}
      {kind === 'delete' && database === 'postgresql' && (
        <p className="mt-2 text-xs text-muted-foreground">
          PostgreSQL may send only the key of a deleted row. Other fields are then empty here.
        </p>
      )}
    </section>
  )
}

function Value({ value, className }: { value?: string; className?: string }) {
  return (
    <td className={cn('wrap-anywhere whitespace-pre-wrap', className)}>
      {value === undefined ? (
        <span className="font-sans text-muted-foreground">None</span>
      ) : isNotSent(value) ? (
        <span className="font-sans text-muted-foreground">Not sent, because it did not change</span>
      ) : (
        value
      )}
    </td>
  )
}

/** Why an update does not say what changed. */
function explain({ kind, before, database, table }: Change, changed: boolean) {
  if (kind !== 'update' || changed) return
  if (before) return 'No field of the row has another value than before.'
  if (database !== 'postgresql') return 'The database did not send the old values, so this is only the new row.'
  return (
    <>
      PostgreSQL did not send the old values, so this is only the new row. To get them for later changes, run{' '}
      <code className="font-mono text-[13px] wrap-anywhere">ALTER TABLE {table || 'name'} REPLICA IDENTITY FULL</code> in the
      database. It then writes more to its log.
    </>
  )
}
