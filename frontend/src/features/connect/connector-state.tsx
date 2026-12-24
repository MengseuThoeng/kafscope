import { StatusDot, type Tone } from '@/components/ui/status-dot'
import { formatNumber } from '@/lib/format'
import type { Connector } from './api'

const states: Record<string, [Tone, string]> = {
  RUNNING: ['good', 'Running'],
  PAUSED: ['unknown', 'Paused'],
  STOPPED: ['unknown', 'Stopped'],
  FAILED: ['bad', 'Failed'],
  UNASSIGNED: ['warning', 'Waiting for a worker'],
  RESTARTING: ['warning', 'Restarting'],
}

/** `failed` is for a connector that runs while some of its tasks do not. */
export function ConnectorState({ state, failed }: { state: string; failed?: boolean }) {
  const [known, label] = states[state] ?? ['unknown', state || 'Unknown']
  const tone = failed && known === 'good' ? 'warning' : known
  return (
    <span className="flex items-center gap-2 whitespace-nowrap">
      <StatusDot tone={tone} />
      {label}
    </span>
  )
}

/** "2 of 3 running", with what failed in front. */
export function TaskSummary({ tasks }: Pick<Connector, 'tasks'>) {
  if (tasks.length === 0) return <span className="text-muted-foreground">None</span>
  const failed = tasks.filter((t) => t.state === 'FAILED').length
  const running = tasks.filter((t) => t.state === 'RUNNING').length
  return (
    <span className="whitespace-nowrap tabular-nums">
      {failed > 0 && <span className="text-destructive">{formatNumber(failed)} failed, </span>}
      {formatNumber(running)} of {formatNumber(tasks.length)} running
    </span>
  )
}

/** `io.debezium.connector.mysql.MySqlConnector` is "MySqlConnector". */
export const shortClass = (name: string) => name.split('.').at(-1)!

/**
 * The line of a Java stack trace that says the most: the last cause. The first
 * line is often only "Tolerance exceeded in error handler".
 */
export function reasonIn(trace: string) {
  const lines = trace.split('\n')
  const line = lines.findLast((l) => l.startsWith('Caused by: '))?.slice('Caused by: '.length) ?? lines[0]!
  // Without the package of the exception.
  return line.trim().replace(/^(?:[\w$]+\.)+(?=[\w$]+(?::|$))/, '')
}
