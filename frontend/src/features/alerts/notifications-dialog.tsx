import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input, Select } from '@/components/ui/field'
import { ApiError } from '@/lib/api'
import { useSaveNotifications, useTestNotifications, type Format, type Notifications } from './api'

export const formats: Record<Format, string> = {
  slack: 'Slack, Mattermost or Google Chat',
  discord: 'Discord',
  json: 'JSON, for your own service',
}

export function NotificationsDialog({ current, onClose }: { current: Notifications; onClose: () => void }) {
  const save = useSaveNotifications()
  const test = useTestNotifications()
  const [url, setUrl] = useState('')
  const [format, setFormat] = useState<Format>(current.format || 'slack')
  const error = save.error ?? test.error
  const field = error instanceof ApiError ? error.field : undefined
  const busy = save.isPending || test.isPending
  const saved = !!current.host && !url.trim()
  const reset = () => {
    save.reset()
    test.reset()
  }
  return (
    <FormDialog title="Notifications" onClose={onClose}>
      <form
        noValidate
        className="space-y-4 p-5"
        onSubmit={(e) => {
          e.preventDefault()
          reset()
          save.mutate({ url, format }, { onSuccess: onClose })
        }}
      >
        <p className="leading-relaxed text-muted-foreground">
          Kafscope posts a message to a webhook when an alert starts and when it ends. This covers the alerts of all
          clusters.
        </p>
        {current.host && (
          <p>
            Sent to <span className="font-mono text-[13px] break-all">{current.host}</span> now.
          </p>
        )}
        <Field label="Format" error={field === 'format' ? error?.message : undefined}>
          {(control) => (
            <Select {...control} value={format} onChange={(e) => setFormat(e.target.value as Format)}>
              {Object.entries(formats).map(([value, label]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <Field
          label={current.host ? 'New webhook address' : 'Webhook address'}
          hint="It is stored encrypted and never shown again, because everyone who knows it can post there."
          error={field === 'url' ? error?.message : undefined}
        >
          {(control) => (
            <Input
              {...control}
              type="url"
              autoFocus
              autoComplete="off"
              spellCheck={false}
              placeholder="https://hooks.slack.com/services/..."
              value={url}
              onChange={(e) => {
                reset()
                setUrl(e.target.value)
              }}
            />
          )}
        </Field>
        <p role="status" className={test.isSuccess ? undefined : 'sr-only'}>
          {test.isSuccess && 'Test message sent. Check that it arrived.'}
        </p>
        {error && !field && (
          <p role="alert" className="text-destructive">
            {error.message}
          </p>
        )}
        <div className="flex flex-wrap justify-end gap-2 pt-1">
          {current.host && (
            <Button
              variant="outline"
              className="mr-auto"
              disabled={busy}
              onClick={() => {
                reset()
                save.mutate(undefined, { onSuccess: onClose })
              }}
            >
              Stop sending
            </Button>
          )}
          <Button
            variant="outline"
            disabled={busy}
            onClick={() => {
              reset()
              test.mutate({ url, format })
            }}
          >
            {saved ? 'Test the current one' : 'Send a test'}
          </Button>
          <Button type="submit" disabled={busy || saved}>
            Save
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
