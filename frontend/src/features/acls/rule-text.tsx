import { StatusDot } from '@/components/ui/status-dot'
import { operationLabel, resourceLabel, userName, type Rule } from './api'

/** The topic, group or other resource of a rule. `inline` is for the middle of a sentence. */
export function RuleResource({ rule, inline }: { rule: Rule; inline?: boolean }) {
  const label = resourceLabel(rule.resource)
  // Keeps the ID in transactional ID.
  const lower = label.charAt(0).toLowerCase() + label.slice(1)
  const kind = inline ? lower : label
  if (rule.resource === 'CLUSTER') return inline ? 'the cluster' : kind
  if (rule.name === '*' && rule.pattern === 'LITERAL') return `${inline ? 'every' : 'Every'} ${lower}`
  return (
    <>
      {kind}
      {rule.pattern === 'PREFIXED' && ' starting with'} <span className="font-mono text-[13px] break-all">{rule.name}</span>
    </>
  )
}

/** A rule as a sentence. */
export function RuleText({ rule }: { rule: Rule }) {
  return (
    <>
      <span className={rule.allow ? undefined : 'text-destructive'}>{rule.allow ? 'Allow' : 'Deny'}</span>{' '}
      <span className="font-medium break-all">{userName(rule.principal)}</span>
      {': '}
      {rule.operations.map(operationLabel).join(', ')} on <RuleResource rule={rule} inline />
      {rule.host !== '*' && (
        <>
          {' from '}
          <span className="font-mono text-[13px]">{rule.host}</span>
        </>
      )}
    </>
  )
}

export function Warnings({ warnings }: { warnings: string[] }) {
  if (warnings.length === 0) return null
  return (
    <ul className="space-y-2">
      {warnings.map((w) => (
        <li key={w} className="flex gap-2.5 leading-relaxed break-words">
          <span className="mt-2 flex shrink-0">
            <StatusDot tone="warning" />
          </span>
          <span className="min-w-0">{w}</span>
        </li>
      ))}
    </ul>
  )
}
