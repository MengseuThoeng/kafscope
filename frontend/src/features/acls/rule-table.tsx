import { Trash2 } from 'lucide-react'
import { useState } from 'react'
import { SortHeader } from '@/components/list'
import { Button } from '@/components/ui/button'
import { Table } from '@/components/ui/table'
import { useCan } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { operationLabel, userName, type Rule } from './api'
import { RemoveDialog } from './remove-dialog'
import { RuleResource } from './rule-text'

/** Permissions decide who gets at the data, so only admins change them. */
export const useCanChangeRules = (cluster: Cluster) => useCan('admin') && !cluster.readOnly

interface Props {
  cluster: Cluster
  rules: Rule[]
  sort?: string
  onSort?: (sort: string) => void
}

export function RuleTable({ cluster, rules, sort = '', onSort }: Props) {
  const canChange = useCanChangeRules(cluster)
  const [removing, setRemoving] = useState<Rule>()
  return (
    <>
      <Table className="min-w-2xl">
        <thead>
          <tr>
            {onSort ? <SortHeader by="principal" label="User" sort={sort} onSort={onSort} /> : <th scope="col">User</th>}
            <th scope="col">Access</th>
            <th scope="col">Operations</th>
            {onSort ? <SortHeader by="resource" label="On" sort={sort} onSort={onSort} /> : <th scope="col">On</th>}
            <th scope="col">From address</th>
            {canChange && (
              <th scope="col">
                <span className="sr-only">Actions</span>
              </th>
            )}
          </tr>
        </thead>
        <tbody>
          {rules.map((r) => (
            <tr key={JSON.stringify([r.principal, r.allow, r.resource, r.name, r.pattern, r.host])}>
              <td className="min-w-32">
                {r.principal === 'User:*' ? 'Everyone' : <span className="font-mono text-[13px] font-medium break-all">{userName(r.principal)}</span>}
              </td>
              <td className={r.allow ? undefined : 'text-destructive'}>{r.allow ? 'Allow' : 'Deny'}</td>
              <td>{r.operations.map(operationLabel).join(', ')}</td>
              <td>
                <RuleResource rule={r} />
              </td>
              <td className={r.host === '*' ? 'text-muted-foreground' : 'font-mono text-[13px]'}>{r.host === '*' ? 'Any' : r.host}</td>
              {canChange && (
                <td className="w-0 text-right">
                  {/* Kafka's own tools have to remove what Kafscope can't name. */}
                  {![r.resource, r.pattern, ...r.operations].includes('UNKNOWN') && (
                    <Button
                      variant="ghost"
                      size="icon"
                      className="-my-1.5"
                      aria-label={`Remove rule for ${userName(r.principal)}`}
                      onClick={() => setRemoving(r)}
                    >
                      <Trash2 />
                    </Button>
                  )}
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </Table>
      {removing && <RemoveDialog clusterId={cluster.id} rule={removing} onClose={() => setRemoving(undefined)} />}
    </>
  )
}
