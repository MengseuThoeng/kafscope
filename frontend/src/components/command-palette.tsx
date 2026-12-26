import { Command } from 'cmdk'
import { useQuery } from '@tanstack/react-query'
import { Braces, Database, MoonStar, Plus, ScrollText, Search, Rows3, Settings2, Sun, UserCog, Users } from 'lucide-react'
import { Dialog } from 'radix-ui'
import { useState } from 'react'
import { useNavigate } from 'react-router'
import { useCan } from '@/features/auth/api'
import { clustersQuery } from '@/features/clusters/api'
import { ClusterMark } from '@/features/clusters/cluster-label'
import { clusterPath, useCurrentCluster } from '@/features/clusters/current-cluster'
import { groupsQuery } from '@/features/consumers/api'
import { schemasQuery } from '@/features/schemas/api'
import { topicsQuery } from '@/features/topics/api'
import { toggleTheme, useTheme } from '@/lib/theme'
import { navItems } from './nav'
import { Kbd } from './ui/kbd'

const itemClass =
  'flex h-9 cursor-pointer items-center gap-2.5 rounded-md px-2.5 data-[selected=true]:bg-accent data-[selected=true]:text-accent-foreground [&_svg]:size-4 [&_svg]:text-muted-foreground'

interface Props {
  open: boolean
  onOpenChange: (open: boolean) => void
}

export function CommandPalette({ open, onOpenChange }: Props) {
  const navigate = useNavigate()
  const theme = useTheme()
  const admin = useCan('admin')
  const current = useCurrentCluster()
  const { data: clusters = [] } = useQuery(clustersQuery)

  const [text, setText] = useState('')
  const search = text.trim()
  const topics = useQuery({
    ...topicsQuery(current?.id ?? '', { search, pageSize: 6 }),
    enabled: open && !!current && search.length > 1,
    refetchInterval: false,
  })
  const groups = useQuery({
    ...groupsQuery(current?.id ?? '', { search, pageSize: 4 }),
    enabled: open && !!current && search.length > 1,
    refetchInterval: false,
  })
  const schemas = useQuery({
    ...schemasQuery(current?.id ?? '', { search, pageSize: 4 }),
    enabled: open && !!current?.schemaRegistry.url && search.length > 1,
  })
  const found = search.length > 1 ? (topics.data?.topics ?? []) : []
  const foundGroups = search.length > 1 ? (groups.data?.groups ?? []) : []
  const foundSchemas = search.length > 1 ? (schemas.data?.schemas ?? []) : []

  const run = (action: () => void) => () => {
    onOpenChange(false)
    setText('')
    action()
  }

  return (
    <Dialog.Root
      open={open}
      onOpenChange={(next) => {
        onOpenChange(next)
        setText('')
      }}
    >
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-black/50" />
        <Dialog.Content
          aria-describedby={undefined}
          className="fixed top-[15vh] left-1/2 z-50 w-[min(34rem,calc(100vw-2rem))] -translate-x-1/2 overflow-hidden rounded-lg border border-input bg-popover text-popover-foreground shadow-2xl"
        >
          <Dialog.Title className="sr-only">Search</Dialog.Title>
          <Command label="Search" loop>
            <div className="flex items-center gap-2.5 border-b px-4">
              <Search className="size-4 text-muted-foreground" />
              <Command.Input
                value={text}
                onValueChange={setText}
                placeholder="Go to a topic, group, schema or page, or run a command"
                className="h-11 flex-1 bg-transparent outline-none placeholder:text-muted-foreground"
              />
            </div>
            <Command.List className="max-h-80 overflow-y-auto p-1.5">
              <Command.Empty className="px-2.5 py-6 text-center text-muted-foreground">
                Nothing matches that search.
              </Command.Empty>
              {navItems(current).map(({ page, label, icon: Icon, key }) => (
                <Command.Item
                  key={page}
                  className={itemClass}
                  onSelect={run(() => void navigate(current ? clusterPath(current.id, page) : '/clusters'))}
                >
                  <Icon />
                  {label}
                  <span className="ml-auto flex gap-1">
                    <Kbd>G</Kbd>
                    <Kbd>{key.toUpperCase()}</Kbd>
                  </span>
                </Command.Item>
              ))}
              {current &&
                found.map((t) => (
                  <Command.Item
                    key={t.name}
                    value={`Topic ${t.name}`}
                    className={itemClass}
                    onSelect={run(() => void navigate(clusterPath(current.id, `topics/${encodeURIComponent(t.name)}`)))}
                  >
                    <Rows3 />
                    <span className="truncate font-mono text-[13px]">{t.name}</span>
                  </Command.Item>
                ))}
              {current &&
                foundGroups.map((g) => (
                  <Command.Item
                    key={g.name}
                    value={`Consumer group ${g.name}`}
                    className={itemClass}
                    onSelect={run(() => void navigate(clusterPath(current.id, `consumers/${encodeURIComponent(g.name)}`)))}
                  >
                    <Users />
                    <span className="truncate font-mono text-[13px]">{g.name}</span>
                    <span className="ml-auto text-xs text-muted-foreground">Consumer group</span>
                  </Command.Item>
                ))}
              {current &&
                foundSchemas.map((s) => (
                  <Command.Item
                    key={s.subject}
                    value={`Schema ${s.subject}`}
                    className={itemClass}
                    onSelect={run(() => void navigate(clusterPath(current.id, `schemas/${encodeURIComponent(s.subject)}`)))}
                  >
                    <Braces />
                    <span className="truncate font-mono text-[13px]">{s.subject}</span>
                    <span className="ml-auto text-xs text-muted-foreground">Schema</span>
                  </Command.Item>
                ))}
              {clusters
                .filter((c) => c.id !== current?.id)
                .map((c) => (
                  <Command.Item
                    key={c.id}
                    value={`Switch to cluster ${c.name}`}
                    className={itemClass}
                    onSelect={run(() => void navigate(clusterPath(c.id, 'brokers')))}
                  >
                    <Database />
                    Switch to {c.name}
                    <ClusterMark color={c.color} />
                  </Command.Item>
                ))}
              <Command.Item className={itemClass} onSelect={run(() => void navigate('/clusters'))}>
                <Settings2 />
                {admin ? 'Manage clusters' : 'All clusters'}
              </Command.Item>
              {admin && (
                <>
                  <Command.Item className={itemClass} onSelect={run(() => void navigate('/clusters/new'))}>
                    <Plus />
                    Add cluster
                  </Command.Item>
                  <Command.Item className={itemClass} keywords={['login', 'accounts']} onSelect={run(() => void navigate('/users'))}>
                    <UserCog />
                    Users
                  </Command.Item>
                  <Command.Item className={itemClass} keywords={['history']} onSelect={run(() => void navigate('/audit'))}>
                    <ScrollText />
                    Audit log
                  </Command.Item>
                </>
              )}
              <Command.Item className={itemClass} keywords={['theme']} onSelect={run(toggleTheme)}>
                {theme === 'dark' ? <Sun /> : <MoonStar />}
                {theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
              </Command.Item>
            </Command.List>
          </Command>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}
