import type { UseMutationResult } from '@tanstack/react-query'
import { useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input } from '@/components/ui/field'
import type { Config } from '@/features/brokers/api'
import { explainSetting } from '@/lib/format'

interface Props {
  /** Saves the setting of the topic or group. */
  alter: UseMutationResult<void, Error, { set?: Record<string, string>; reset?: string[] }>
  setting: Config
  onClose: () => void
}

export function EditSettingDialog({ alter, setting, onClose }: Props) {
  const [value, setValue] = useState(setting.value ?? '')
  const isSet = setting.source === 'topic' || setting.source === 'group'
  const meaning = explainSetting(setting.name, value)

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    alter.mutate({ set: { [setting.name]: value.trim() } }, { onSuccess: onClose })
  }

  return (
    <FormDialog title="Edit setting" onClose={onClose}>
      <form onSubmit={submit}>
        <div className="p-5">
          <Field
            label={setting.name}
            error={alter.error?.message}
            hint={[meaning && `That is ${meaning}.`, setting.default !== null && `Default: ${setting.default || 'empty'}`]
              .filter(Boolean)
              .join(' ')}
          >
            {(control) => (
              <Input
                {...control}
                autoFocus
                autoComplete="off"
                spellCheck={false}
                className="font-mono text-[13px]"
                value={value}
                onChange={(e) => setValue(e.target.value)}
              />
            )}
          </Field>
        </div>
        <div className="flex flex-wrap justify-end gap-2 border-t px-5 py-3">
          {isSet && (
            <Button
              variant="outline"
              className="mr-auto"
              disabled={alter.isPending}
              onClick={() => alter.mutate({ reset: [setting.name] }, { onSuccess: onClose })}
            >
              Use the default
            </Button>
          )}
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={alter.isPending || (isSet && value.trim() === setting.value)}>
            Save
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
