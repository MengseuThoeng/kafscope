import { useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Textarea } from '@/components/ui/field'

export interface Pasted {
  name?: string
  config: Record<string, string>
}

/** Reads the JSON that Kafka Connect takes: `{"name", "config"}`, or only the settings. Throws a message for the user. */
export function parseConnector(text: string): Pasted {
  let data: unknown
  try {
    data = JSON.parse(text)
  } catch {
    throw new Error('This is not valid JSON.')
  }
  const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
  if (!isObject(data)) throw new Error('Paste an object with settings, such as {"connector.class": "…"}.')
  const whole = isObject(data.config)
  const settings = whole ? (data.config as Record<string, unknown>) : data
  const config: Record<string, string> = {}
  for (const [name, value] of Object.entries(settings)) {
    if (value === null) continue
    if (typeof value === 'object') throw new Error(`The value of ${name} must be text, not a list or an object.`)
    // JSON.parse has rounded it already.
    if (typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new Error(`Put the number of ${name} in quotes, because it is too long.`)
    }
    config[name] = String(value)
  }
  const name = whole ? data.name : config.name
  delete config.name
  if (Object.keys(config).length === 0) throw new Error('There are no settings in this.')
  return { name: typeof name === 'string' ? name : undefined, config }
}

export function PasteJsonDialog({ onPaste, onClose }: { onPaste: (pasted: Pasted) => void; onClose: () => void }) {
  const [text, setText] = useState('')
  const [error, setError] = useState<string>()
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    try {
      onPaste(parseConnector(text))
    } catch (err) {
      setError((err as Error).message)
    }
  }
  return (
    <FormDialog title="Paste JSON" onClose={onClose}>
      <form onSubmit={submit} className="flex min-h-0 flex-col">
        <div className="overflow-y-auto p-5">
          <Field
            label="Settings"
            error={error}
            hint="As in the documentation of a connector. This fills in the form and saves nothing yet."
          >
            {(control) => (
              <Textarea
                {...control}
                autoFocus
                rows={14}
                spellCheck={false}
                className="font-mono text-[13px]"
                placeholder={'{\n  "name": "…",\n  "config": {\n    "connector.class": "…"\n  }\n}'}
                value={text}
                onChange={(e) => {
                  setText(e.target.value)
                  setError(undefined)
                }}
              />
            )}
          </Field>
        </div>
        <div className="flex justify-end gap-2 border-t px-5 py-3">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={!text.trim()}>
            Fill in
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
