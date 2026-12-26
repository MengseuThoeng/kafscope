import { useQuery } from '@tanstack/react-query'
import { CircleUserRound, KeyRound, LogOut, ScrollText, ShieldCheck, Users } from 'lucide-react'
import { DropdownMenu } from 'radix-ui'
import { useState } from 'react'
import { useNavigate } from 'react-router'
import { Button } from '@/components/ui/button'
import { roles, sessionQuery, useCan, useSignOut } from './api'
import { PasswordDialog } from './password-dialog'

const itemClass =
  'flex min-h-8 cursor-pointer items-center gap-2.5 rounded-md px-2 outline-none data-[highlighted]:bg-accent data-[highlighted]:text-accent-foreground [&_svg]:size-4 [&_svg]:shrink-0 [&_svg]:text-muted-foreground'

/** Who is signed in, and the pages about users. */
export function AccountMenu() {
  const { data: session } = useQuery({ ...sessionQuery, enabled: false })
  const admin = useCan('admin')
  const signOut = useSignOut()
  const navigate = useNavigate()
  const [changing, setChanging] = useState(false)
  const user = session?.user
  return (
    <>
      <DropdownMenu.Root>
        <DropdownMenu.Trigger asChild>
          <Button variant="ghost" size="icon" aria-label={user ? `Account: ${user.name}` : 'Login and audit log'}>
            <CircleUserRound />
          </Button>
        </DropdownMenu.Trigger>
        <DropdownMenu.Portal>
          <DropdownMenu.Content
            align="end"
            sideOffset={4}
            className="z-50 w-56 rounded-lg border border-input bg-popover p-1 text-popover-foreground shadow-xl"
          >
            <DropdownMenu.Label className="px-2 py-1.5">
              <span className="block truncate font-medium">{user ? user.name : 'Login is off'}</span>
              <span className="block text-xs text-muted-foreground">
                {user ? (Object.keys(user.clusters ?? {}).length > 0 ? 'Your role depends on the cluster.' : roles[user.role].label) : 'Everyone who opens Kafscope can do everything.'}
              </span>
            </DropdownMenu.Label>
            <DropdownMenu.Separator className="my-1 h-px bg-border" />
            {admin && (
              <>
                <DropdownMenu.Item className={itemClass} onSelect={() => void navigate('/users')}>
                  {user ? <Users /> : <ShieldCheck />}
                  {user ? 'Users' : 'Set up login'}
                </DropdownMenu.Item>
                <DropdownMenu.Item className={itemClass} onSelect={() => void navigate('/audit')}>
                  <ScrollText />
                  Audit log
                </DropdownMenu.Item>
              </>
            )}
            {user && (
              <>
                {!user.sso && (
                  <DropdownMenu.Item className={itemClass} onSelect={() => setChanging(true)}>
                    <KeyRound />
                    Change password
                  </DropdownMenu.Item>
                )}
                <DropdownMenu.Item className={itemClass} onSelect={() => signOut.mutate()}>
                  <LogOut />
                  Sign out
                </DropdownMenu.Item>
              </>
            )}
          </DropdownMenu.Content>
        </DropdownMenu.Portal>
      </DropdownMenu.Root>
      {changing && <PasswordDialog onClose={() => setChanging(false)} />}
    </>
  )
}
