import { CircleHelp } from 'lucide-react'
import { useId, useState } from 'react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/field'

const examples: [string, string][] = [
  ['status = paid', 'A field in the JSON of the value. Capital letters matter.'],
  ['customer.id = 7 and total > 100', 'Fields inside other fields, and more than one condition.'],
  ['items.sku = book', 'Any entry of a list.'],
  ['key = order-5', 'The key. Use key.id for a field in a JSON key.'],
  ['headers.source contains web', 'A header. contains ignores capital letters.'],
  ['name = "Tom and Jerry"', 'Quotes, for a value with “and” in it.'],
  ['value = null', 'Messages without a value.'],
]

interface Props {
  value: string
  onChange: (value: string) => void
  error?: string
}

/** Conditions on fields, with help on how to write them. Goes in a form that wraps. */
export function WhereField({ value, onChange, error }: Props) {
  const [help, setHelp] = useState(false)
  const id = useId()
  return (
    <>
      <div className="flex w-72 max-w-full items-center gap-1 xl:w-96">
        <Input
          type="search"
          aria-label="Where"
          aria-invalid={!!error || undefined}
          aria-describedby={error && `${id}-error`}
          placeholder="Where status = paid"
          maxLength={500}
          spellCheck={false}
          autoComplete="off"
          autoCapitalize="off"
          value={value}
          onChange={(e) => onChange(e.target.value)}
        />
        <Button
          variant="ghost"
          size="icon"
          aria-label="How to search by field"
          title="How to search by field"
          aria-expanded={help}
          aria-controls={`${id}-help`}
          onClick={() => setHelp(!help)}
        >
          <CircleHelp />
        </Button>
      </div>
      {error && (
        <p id={`${id}-error`} role="alert" className="order-last basis-full text-xs text-destructive">
          {error}
        </p>
      )}
      {help && (
        <div id={`${id}-help`} className="order-last basis-full rounded-md border bg-popover p-3 text-xs">
          <dl className="grid gap-x-6 gap-y-1.5 sm:grid-cols-[auto_1fr]">
            {examples.map(([example, meaning]) => (
              <div key={example} className="contents">
                <dt>
                  <button
                    type="button"
                    className="text-left font-mono underline-offset-4 hover:underline"
                    onClick={() => onChange(example)}
                  >
                    {example}
                  </button>
                </dt>
                <dd className="text-muted-foreground max-sm:mb-1.5">{meaning}</dd>
              </div>
            ))}
          </dl>
          <p className="mt-3 text-muted-foreground">
            Compare with <span className="font-mono text-foreground">= != &gt; &gt;= &lt; &lt;= contains</span>. Only
            messages that have the field are found.
          </p>
        </div>
      )}
    </>
  )
}
