import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input } from '@/components/ui/field'
import { ApiError } from '@/lib/api'
import { useChangePassword } from './api'

export const passwordHint = 'At least 12 characters. A few random words work well.'

export function PasswordDialog({ onClose }: { onClose: () => void }) {
  const change = useChangePassword()
  const [current, setCurrent] = useState('')
  const [password, setPassword] = useState('')
  const [repeat, setRepeat] = useState('')
  const [differs, setDiffers] = useState(false)
  const field = change.error instanceof ApiError ? change.error.field : undefined
  const errorFor = (f: string) => (field === f ? change.error?.message : undefined)

  if (change.isSuccess) {
    return (
      <FormDialog title="Change password" onClose={onClose}>
        <div className="p-5">
          <p role="status">Your password is changed. Your other sessions are signed out.</p>
          <div className="mt-5 flex justify-end">
            <Button onClick={onClose}>Done</Button>
          </div>
        </div>
      </FormDialog>
    )
  }
  return (
    <FormDialog title="Change password" onClose={onClose}>
      <form
        className="space-y-4 p-5"
        noValidate
        onSubmit={(e) => {
          e.preventDefault()
          setDiffers(password !== repeat)
          if (password === repeat) change.mutate({ current, password })
        }}
      >
        <Field label="Current password" error={errorFor('current')}>
          {(control) => (
            <Input
              {...control}
              autoFocus
              type="password"
              autoComplete="current-password"
              value={current}
              onChange={(e) => setCurrent(e.target.value)}
            />
          )}
        </Field>
        <Field label="New password" hint={passwordHint} error={errorFor('password')}>
          {(control) => (
            <Input
              {...control}
              type="password"
              autoComplete="new-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          )}
        </Field>
        <RepeatPassword value={repeat} onChange={setRepeat} differs={differs && password !== repeat} />
        {change.error && !field && (
          <p role="alert" className="text-destructive">
            {change.error.message}
          </p>
        )}
        <div className="flex justify-end gap-2 pt-1">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={change.isPending}>
            Change password
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}

interface RepeatProps {
  value: string
  onChange: (value: string) => void
  differs: boolean
}

export const RepeatPassword = ({ value, onChange, differs }: RepeatProps) => (
  <Field label="Repeat the new password" error={differs ? 'This is not the same password.' : undefined}>
    {(control) => (
      <Input
        {...control}
        type="password"
        autoComplete="new-password"
        value={value}
        onChange={(e) => onChange(e.target.value)}
      />
    )}
  </Field>
)
