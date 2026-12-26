import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef, useState, type ReactNode } from 'react'
import { useLocation, useSearchParams } from 'react-router'
import { Logo } from '@/components/logo'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Field, Input } from '@/components/ui/field'
import { onSignedOut } from '@/lib/api'
import { sessionQuery, signedOut, useStartSession, type Session } from './api'

/** Shows the app to those who may use it, and the sign-in page to everyone else. */
export function AuthGate({ children }: { children: ReactNode }) {
  const client = useQueryClient()
  const session = useQuery(sessionQuery)

  useEffect(
    () => onSignedOut(() => client.setQueryData(sessionQuery.queryKey, signedOut)),
    [client],
  )

  if (!session.data) {
    return session.isError ? (
      <main className="p-8">
        <title>Kafscope</title>
        <QueryError title="Can't open Kafscope" query={session} />
      </main>
    ) : null
  }
  return session.data.login && !session.data.user ? <SignInPage session={session.data} /> : children
}

const problems: Record<string, string> = {
  failed: 'Signing in did not work. Try again, or ask an admin to look at the log of Kafscope.',
  expired: 'This took too long or was started in another browser. Try again.',
  cancelled: 'Signing in was cancelled.',
  domain: 'Your email address is not allowed here. Use your company account, or ask an admin.',
}

function SignInPage({ session: { sso, password: withPassword = true } }: { session: Session }) {
  const location = useLocation()
  const [params] = useSearchParams()
  const problem = params.get('sso')
  // Comes back to this page, but without the problem of the last time.
  const back = problem ? '/' : location.pathname + location.search
  const client = useQueryClient()
  const signIn = useStartSession('/session')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const passwordRef = useRef<HTMLInputElement>(null)

  // The next user must not see what the last one could.
  useEffect(() => client.removeQueries({ predicate: (q) => q.queryKey[0] !== sessionQuery.queryKey[0] }), [client])

  return (
    <main className="flex min-h-dvh items-start justify-center px-5 pt-[18vh]">
      <title>Sign in – Kafscope</title>
      <div className="w-full max-w-xs">
        <Logo className="size-7" />
        <h1 className="mt-4 mb-6 text-lg font-semibold tracking-tight">Sign in to Kafscope</h1>
        {sso && (
          <>
            {problem && (
              <p role="alert" className="mb-4 leading-relaxed text-destructive">
                {problems[problem] ?? problems.failed}
              </p>
            )}
            <Button asChild className="h-9 w-full">
              {/* A page of the server, which leads on to the provider. */}
              <a href={`/api/v1/session/sso?to=${encodeURIComponent(back)}`}>Sign in with {sso.name}</a>
            </Button>
          </>
        )}
        {sso && withPassword && <p className="my-6 border-t pt-6 text-muted-foreground">Or use an account with a password.</p>}
        {withPassword && (
          <form
            onSubmit={(e) => {
              e.preventDefault()
              signIn.mutate({ username, password }, { onError: () => passwordRef.current?.select() })
            }}
          >
            <div className="space-y-4">
              <Field label="Username">
                {(control) => (
                  <Input
                    {...control}
                    autoFocus={!sso}
                    required
                    autoComplete="username"
                    autoCapitalize="none"
                    spellCheck={false}
                    className="h-9"
                    value={username}
                    onChange={(e) => setUsername(e.target.value)}
                  />
                )}
              </Field>
              <Field label="Password">
                {(control) => (
                  <Input
                    {...control}
                    ref={passwordRef}
                    required
                    type="password"
                    autoComplete="current-password"
                    className="h-9"
                    value={password}
                    onChange={(e) => setPassword(e.target.value)}
                  />
                )}
              </Field>
            </div>
            <p role="alert" className="text-destructive not-empty:mt-4">
              {signIn.error?.message}
            </p>
            <Button type="submit" variant={sso ? 'outline' : 'default'} className="mt-5 h-9 w-full" disabled={signIn.isPending}>
              {signIn.isPending ? 'Signing in' : 'Sign in'}
            </Button>
          </form>
        )}
      </div>
    </main>
  )
}
