import { X } from 'lucide-react'
import { useId, type ClipboardEvent } from 'react'
import { Button } from '@/components/ui/button'
import { Input, Select, Textarea } from '@/components/ui/field'
import type { ConnectorSetting, SettingDefinition } from './api'

interface Props {
  name: string
  value: string
  onChange: (value: string) => void
  onRemove: () => void
  /** Missing for settings that the connector does not describe. */
  definition?: SettingDefinition
  /** What the connector has now. */
  saved?: ConnectorSetting
  error?: string
  /** Puts the cursor here when it appears. */
  autoFocus?: boolean
}

/** One setting of a connector: its name, a control that suits its type, and what it does. */
export function SettingField({ name, value, onChange, onRemove, definition: d, saved, error, autoFocus }: Props) {
  const id = useId()
  const secret = d?.type === 'PASSWORD' || (saved?.hidden && !saved.value)
  const fallback = d?.default ? `Default: ${d.default}` : undefined
  const control = {
    id,
    'aria-invalid': error ? (true as const) : undefined,
    'aria-describedby': error ? `${id}-error` : undefined,
    'aria-required': d?.required || undefined,
    className: 'font-mono text-[13px]',
    autoFocus,
    value,
  }
  // An input drops line breaks, and a private key needs them.
  const onPaste = (e: ClipboardEvent<HTMLInputElement>) => {
    const text = e.clipboardData.getData('text')
    if (!text.trim().includes('\n')) return
    e.preventDefault()
    onChange(text)
  }
  return (
    <div className="grid gap-x-6 gap-y-1.5 border-b py-3.5 md:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      <div className="md:pt-1.5">
        <label htmlFor={id} className="font-mono text-[13px] break-words">
          {name}
        </label>
        {d?.required && <span className="ml-2 text-xs text-muted-foreground">Required</span>}
      </div>
      <div className="min-w-0">
        <div className="flex items-start gap-1">
          {d?.type === 'BOOLEAN' && ['', 'true', 'false'].includes(value) ? (
            <Select {...control} onChange={(e) => onChange(e.target.value)}>
              <option value="">{fallback ?? 'Not set'}</option>
              <option value="true">true</option>
              <option value="false">false</option>
            </Select>
          ) : value.includes('\n') ? (
            <Textarea {...control} rows={6} spellCheck={false} onChange={(e) => onChange(e.target.value)} />
          ) : (
            <Input
              {...control}
              type={secret ? 'password' : 'text'}
              autoComplete={secret ? 'new-password' : 'off'}
              spellCheck={false}
              placeholder={saved?.hidden && !saved.value ? 'Saved, but not shown' : fallback}
              list={d?.values.length ? `${id}-values` : undefined}
              onPaste={onPaste}
              onChange={(e) => onChange(e.target.value)}
            />
          )}
          <Button variant="ghost" size="icon" aria-label={`Remove ${name}`} onClick={onRemove}>
            <X />
          </Button>
        </div>
        {d && d.values.length > 0 && (
          <datalist id={`${id}-values`}>
            {d.values.map((v) => (
              <option key={v} value={v} />
            ))}
          </datalist>
        )}
        {error && (
          <p id={`${id}-error`} className="mt-1.5 text-xs break-words text-destructive">
            {error}
          </p>
        )}
        {saved?.hidden && !error && (
          <p className="mt-1.5 text-xs text-muted-foreground">
            {saved.value
              ? 'The password in it is hidden. To change this, type the password too.'
              : 'Leave empty to keep the saved value.'}
          </p>
        )}
        {d?.help && <Help text={d.help} />}
      </div>
    </div>
  )
}

/** The first sentence, and the rest on request. */
function Help({ text }: { text: string }) {
  const first = /^[\s\S]*?[.;:](?=\s)/.exec(text)?.[0] ?? text
  const style = 'mt-1.5 max-w-[70ch] text-xs leading-relaxed break-words text-muted-foreground'
  if (first.length === text.length) return <p className={style}>{text}</p>
  return (
    <details className={style}>
      <summary className="cursor-pointer">{first}</summary>
      <p className="mt-1 whitespace-pre-line">{text.slice(first.length).trim()}</p>
    </details>
  )
}
