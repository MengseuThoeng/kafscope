import { Check, ChevronsUpDown, Lock, Plus, Settings2 } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { DropdownMenu } from 'radix-ui'
import { useLocation, useNavigate } from 'react-router'
import { Button } from '@/components/ui/button'
import { useCan } from '@/features/auth/api'
import { clustersQuery } from './api'
import { ClusterMark } from './cluster-label'
import { clusterPath, useCurrentCluster } from './current-cluster'

const itemClass =
  'flex min-h-8 cursor-pointer items-center gap-2.5 rounded-md px-2 outline-none data-[highlighted]:bg-accent data-[highlighted]:text-accent-foreground [&_svg]:size-4 [&_svg]:shrink-0 [&_svg]:text-muted-foreground'

export function ClusterSwitcher() {
  const { data: clusters = [], isPending } = useQuery(clustersQuery)
  const current = useCurrentCluster()
  const navigate = useNavigate()
  const admin = useCan('admin')
  const { pathname } = useLocation()

  // Stay on the same kind of page, but not on one topic or group, which the
  // other cluster may not have.
  const page = pathname.match(/^\/c\/[^/]+\/([^/]+)/)?.[1] ?? 'brokers'

  return (
    <DropdownMenu.Root>
      <DropdownMenu.Trigger asChild>
        <Button
          variant="outline"
          className="min-w-0 flex-1 justify-between md:h-9 md:w-full md:flex-none"
          aria-label={current ? `Cluster: ${current.name}${current.readOnly ? ', read-only' : ''}` : 'Choose a cluster'}
        >
          {current && <ClusterMark color={current.color} />}
          <span className="mr-auto truncate">{current?.name ?? (isPending ? 'Loading' : 'No cluster')}</span>
          {/* The page title has the full badge. */}
          {current?.readOnly && <Lock className="text-ring" />}
          <ChevronsUpDown className="text-muted-foreground" />
        </Button>
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content
          align="start"
          sideOffset={4}
          className="z-50 max-h-(--radix-dropdown-menu-content-available-height) w-(--radix-dropdown-menu-trigger-width) min-w-52 overflow-y-auto rounded-lg border border-input bg-popover p-1 text-popover-foreground shadow-xl"
        >
          {clusters.map((c) => (
            <DropdownMenu.Item
              key={c.id}
              className={itemClass}
              onSelect={() => void navigate(clusterPath(c.id, page))}
            >
              <ClusterMark color={c.color} />
              <span className="truncate">{c.name}</span>
              {c.readOnly && (
                <>
                  <Lock className="text-ring!" />
                  <span className="sr-only">Read-only</span>
                </>
              )}
              {c.id === current?.id && <Check className="ml-auto" aria-label="Current" />}
            </DropdownMenu.Item>
          ))}
          {clusters.length > 0 && <DropdownMenu.Separator className="my-1 h-px bg-border" />}
          {admin && (
            <DropdownMenu.Item className={itemClass} onSelect={() => void navigate('/clusters/new')}>
              <Plus />
              Add cluster
            </DropdownMenu.Item>
          )}
          <DropdownMenu.Item className={itemClass} onSelect={() => void navigate('/clusters')}>
            <Settings2 />
            {admin ? 'Manage clusters' : 'All clusters'}
          </DropdownMenu.Item>
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  )
}
