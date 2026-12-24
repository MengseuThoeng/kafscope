import { Plus } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Field, Input } from '@/components/ui/field'

export interface ConnectRow {
  /** Only for React. */
  key: number
  name: string
  url: string
  username: string
  password: string
  /** The address that has a saved password, or empty. */
  savedFor: string
}

interface Props {
  rows: ConnectRow[]
  onChange: (rows: ConnectRow[]) => void
  /** Finds the error of a field, such as `connect.0.url`. */
  errorFor: (field: string) => string | undefined
}

/** The Kafka Connect addresses in the cluster form. */
export function ConnectFields({ rows, onChange, errorFor }: Props) {
  const set = (i: number, change: Partial<ConnectRow>) => onChange(rows.map((r, j) => (j === i ? { ...r, ...change } : r)))
  const add = () =>
    onChange([
      ...rows,
      { key: Math.max(0, ...rows.map((r) => r.key + 1)), name: '', url: '', username: '', password: '', savedFor: '' },
    ])
  return (
    <fieldset className="space-y-4 border-t pt-5">
      <legend className="sr-only">Kafka Connect</legend>
      <div className="flex items-start justify-between gap-4">
        <div>
          <p aria-hidden="true" className="font-medium">
            Kafka Connect
          </p>
          <p className="mt-0.5 text-xs text-muted-foreground">Optional. Shows connectors, and lets you restart them.</p>
        </div>
        <Button variant="outline" onClick={add}>
          <Plus />
          Add address
        </Button>
      </div>
      {errorFor('connect') && <p className="text-xs text-destructive">{errorFor('connect')}</p>}
      {rows.map((r, i) => (
        <div key={r.key} role="group" aria-label={`Kafka Connect ${i + 1}`} className="space-y-4 rounded-md border p-4">
          <div className="grid gap-4 sm:grid-cols-2">
            <Field label="Connect address" error={errorFor(`connect.${i}.url`)}>
              {(control) => (
                <Input
                  {...control}
                  autoFocus={!r.url && !r.savedFor}
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  placeholder="http://connect:8083"
                  value={r.url}
                  onChange={(e) => set(i, { url: e.target.value })}
                />
              )}
            </Field>
            <Field label="Connect name" hint="Optional. Tells several apart." error={errorFor(`connect.${i}.name`)}>
              {(control) => (
                <Input {...control} autoComplete="off" value={r.name} onChange={(e) => set(i, { name: e.target.value })} />
              )}
            </Field>
            <Field label="Connect username" hint="Leave empty for no login.">
              {(control) => (
                <Input
                  {...control}
                  autoComplete="off"
                  value={r.username}
                  onChange={(e) => set(i, { username: e.target.value })}
                />
              )}
            </Field>
            {r.username && (
              <Field
                label="Connect password"
                hint={r.savedFor && r.savedFor === r.url ? 'Leave empty to keep the saved password.' : undefined}
                error={errorFor(`connect.${i}.password`)}
              >
                {(control) => (
                  <Input
                    {...control}
                    type="password"
                    autoComplete="new-password"
                    value={r.password}
                    onChange={(e) => set(i, { password: e.target.value })}
                  />
                )}
              </Field>
            )}
          </div>
          {r.username && r.url.trim().toLowerCase().startsWith('http:') && (
            <p className="border-l-2 border-ring pl-3 text-xs leading-relaxed">
              With http, the password is sent unencrypted over the network.
            </p>
          )}
          <Button variant="ghost" className="-ml-3" onClick={() => onChange(rows.filter((_, j) => j !== i))}>
            Remove
          </Button>
        </div>
      ))}
    </fieldset>
  )
}
