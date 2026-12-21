import { X } from 'lucide-react'
import { AlertDialog as AlertPrimitive, Dialog as DialogPrimitive } from 'radix-ui'
import { useState, type ReactNode } from 'react'
import { cn } from '@/lib/utils'
import { Button } from './button'
import { Field, Input } from './field'

const overlayClass = 'fixed inset-0 z-40 bg-black/50'
const contentClass =
  'fixed top-1/2 left-1/2 z-50 flex max-h-[calc(100dvh-2rem)] w-[calc(100vw-2rem)] -translate-x-1/2 -translate-y-1/2 flex-col rounded-lg border border-input bg-popover text-popover-foreground shadow-2xl'

/** A dialog for forms. It ignores clicks outside, so typed text can't get lost. */
export function FormDialog({ title, onClose, children }: { title: string; onClose: () => void; children: ReactNode }) {
  return (
    <DialogPrimitive.Root open onOpenChange={(open) => !open && onClose()}>
      <DialogPrimitive.Portal>
        <DialogPrimitive.Overlay className={overlayClass} />
        <DialogPrimitive.Content
          aria-describedby={undefined}
          onInteractOutside={(e) => e.preventDefault()}
          className={cn(contentClass, 'max-w-xl')}
        >
          <div className="flex items-center justify-between border-b py-2.5 pr-3 pl-5">
            <DialogPrimitive.Title className="text-base font-semibold">{title}</DialogPrimitive.Title>
            <DialogPrimitive.Close asChild>
              <Button variant="ghost" size="icon" aria-label="Close">
                <X />
              </Button>
            </DialogPrimitive.Close>
          </div>
          {children}
        </DialogPrimitive.Content>
      </DialogPrimitive.Portal>
    </DialogPrimitive.Root>
  )
}

interface ConfirmProps {
  title: string
  description: ReactNode
  /** The user has to type this first, for actions that destroy data. */
  typeToConfirm?: string
  action: string
  pending: boolean
  error?: string
  onConfirm: (typed: string) => void
  onClose: () => void
}

export function ConfirmDialog({
  title,
  description,
  typeToConfirm,
  action,
  pending,
  error,
  onConfirm,
  onClose,
}: ConfirmProps) {
  const [typed, setTyped] = useState('')
  const blocked = pending || (typeToConfirm !== undefined && typed !== typeToConfirm)
  return (
    <AlertPrimitive.Root open onOpenChange={(open) => !open && onClose()}>
      <AlertPrimitive.Portal>
        <AlertPrimitive.Overlay className={overlayClass} />
        <AlertPrimitive.Content className={cn(contentClass, 'max-w-md p-5')}>
          <AlertPrimitive.Title className="text-base font-semibold">{title}</AlertPrimitive.Title>
          <AlertPrimitive.Description className="mt-1.5 leading-relaxed text-muted-foreground">
            {description}
          </AlertPrimitive.Description>
          {typeToConfirm !== undefined && (
            <form
              className="mt-4"
              onSubmit={(e) => {
                e.preventDefault()
                if (!blocked) onConfirm(typed)
              }}
            >
              <Field
                label="Type the name to confirm"
                hint={<span className="font-mono break-all select-all">{typeToConfirm}</span>}
              >
                {(control) => (
                  <Input
                    {...control}
                    autoComplete="off"
                    spellCheck={false}
                    className="font-mono text-[13px]"
                    value={typed}
                    onChange={(e) => setTyped(e.target.value)}
                  />
                )}
              </Field>
            </form>
          )}
          {error && (
            <p role="alert" className="mt-3 text-destructive">
              {error}
            </p>
          )}
          <div className="mt-5 flex justify-end gap-2">
            <AlertPrimitive.Cancel asChild>
              <Button variant="outline">Cancel</Button>
            </AlertPrimitive.Cancel>
            {/* A plain button, so the dialog stays open if the action fails. */}
            <Button variant="destructive" disabled={blocked} onClick={() => onConfirm(typed)}>
              {action}
            </Button>
          </div>
        </AlertPrimitive.Content>
      </AlertPrimitive.Portal>
    </AlertPrimitive.Root>
  )
}
