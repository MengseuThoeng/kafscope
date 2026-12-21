/** Three partitions of a log with a reader's position across them. */
export function Logo({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 20 20" className={className} aria-hidden="true">
      <g className="fill-muted-foreground">
        <rect x="1" y="4" width="13" height="2.5" />
        <rect x="1" y="8.75" width="18" height="2.5" />
        <rect x="1" y="13.5" width="9" height="2.5" />
      </g>
      <rect x="7" y="1" width="2" height="18" className="fill-ring" />
    </svg>
  )
}
