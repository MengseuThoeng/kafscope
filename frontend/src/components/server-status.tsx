import { useQuery } from '@tanstack/react-query'
import { api } from '@/lib/api'
import { cn } from '@/lib/utils'

interface Health {
  status: string
  version: string
}

export function ServerStatus() {
  const { data, isError, isPending } = useQuery({
    queryKey: ['health'],
    queryFn: ({ signal }) => api<Health>('/health', { signal }),
    refetchInterval: 15_000,
    retry: false,
  })

  const text = isPending ? 'Connecting to server' : isError ? 'Server not reachable' : `Server running, ${data.version}`
  return (
    <p role="status" className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
      <span
        className={cn(
          'size-2 shrink-0 rounded-full',
          isPending ? 'bg-muted-foreground' : isError ? 'bg-destructive' : 'bg-success',
        )}
      />
      <span className="truncate">{text}</span>
    </p>
  )
}
