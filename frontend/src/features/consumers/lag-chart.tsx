import { useEffect, useId, useRef, useState, type KeyboardEvent, type PointerEvent } from 'react'
import { formatNumber, formatTime } from '@/lib/format'

export type Point = [time: number, lag: number]

interface Props {
  points: Point[]
  from: number
  to: number
  /** The time between two points. A larger distance is a gap. */
  step: number
  /** Drawn as dashed lines, if they are not far above the data. */
  limits: number[]
}

const height = 200
const margin = { top: 12, right: 12, bottom: 24, left: 52 }
const minute = 60_000
const hour = 60 * minute

const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
/** Large numbers are short, so that they fit next to the axis. */
const axisNumber = (n: number, max: number) => (max >= 10_000 ? compact.format(n) : formatNumber(n))

/** Round numbers from 0 to at least `max`. */
export function lagTicks(max: number) {
  const rough = Math.max(max, 1) / 4
  const power = 10 ** Math.floor(Math.log10(rough))
  const step = Math.max(1, [1, 2, 5, 10].find((n) => n * power >= rough)! * power)
  const ticks = [0]
  while (ticks.at(-1)! < max || ticks.length === 1) ticks.push(ticks.length * step)
  return ticks
}

/** Whole hours or days in the time zone of the browser. */
export function timeTicks(from: number, to: number, room: number) {
  const steps = [10 * minute, 30 * minute, hour, 2 * hour, 4 * hour, 8 * hour, 24 * hour, 48 * hour, 120 * hour, 240 * hour, 720 * hour]
  const step = steps.find((s) => (to - from) / s <= room) ?? 2400 * hour
  const offset = new Date(from).getTimezoneOffset() * minute
  const ticks: number[] = []
  for (let t = Math.ceil((from - offset) / step) * step + offset; t <= to; t += step) ticks.push(t)
  const label = (t: number) => (step >= 24 * hour ? formatTime(t).slice(5, 10) : formatTime(t).slice(11, 16))
  return ticks.map((t) => ({ time: t, label: label(t) }))
}

/** Splits the points where values are missing, so that no line goes across. */
export function segments(points: Point[], step: number) {
  const out: Point[][] = []
  points.forEach((p, i) => {
    if (i === 0 || p[0] - points[i - 1]![0] > 2.5 * step) out.push([])
    out.at(-1)!.push(p)
  })
  return out
}

export function LagChart({ points, from, to, step, limits }: Props) {
  const box = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(800)
  const [active, setActive] = useState<number>()
  const helpId = useId()

  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(Math.max(240, entry!.contentRect.width)))
    observer.observe(box.current!)
    return () => observer.disconnect()
  }, [])

  const peak = points.reduce((max, [, lag]) => Math.max(max, lag), 0)
  const shown = [...new Set(limits)].filter((l) => l > 0 && l <= Math.max(peak * 2, 10))
  const ticks = lagTicks(Math.max(peak, ...shown))
  const top = ticks.at(-1)!
  const right = width - margin.right
  const bottom = height - margin.bottom
  const x = (t: number) => margin.left + (Math.max(0, t - from) / (to - from)) * (right - margin.left)
  const y = (lag: number) => bottom - (lag / top) * (bottom - margin.top)
  const path = (s: Point[]) => s.map(([t, lag], i) => `${i ? 'L' : 'M'}${x(t).toFixed(1)} ${y(lag).toFixed(1)}`).join('')
  const point = active === undefined ? undefined : points[active]

  const onMove = (e: PointerEvent) => {
    const at = e.clientX - box.current!.getBoundingClientRect().left
    let best = 0
    points.forEach(([t], i) => {
      if (Math.abs(x(t) - at) < Math.abs(x(points[best]![0]) - at)) best = i
    })
    setActive(best)
  }
  const onKey = (e: KeyboardEvent) => {
    const by = { ArrowLeft: -1, ArrowRight: 1 }[e.key]
    if (!by) return
    e.preventDefault()
    setActive((i = points.length - 1) => Math.min(points.length - 1, Math.max(0, i + by)))
  }

  return (
    <div
      ref={box}
      tabIndex={0}
      role="img"
      aria-label={`Lag over time. The highest is ${formatNumber(peak)}, the latest ${formatNumber(points.at(-1)![1])}.`}
      aria-describedby={helpId}
      className="relative"
      onPointerMove={onMove}
      onPointerLeave={() => setActive(undefined)}
      onFocus={(e) => e.currentTarget.matches(':focus-visible') && setActive(points.length - 1)}
      onBlur={() => setActive(undefined)}
      onKeyDown={onKey}
    >
      <span id={helpId} className="sr-only">
        The left and right arrow keys show single values. The table has all of them.
      </span>
      <svg width={width} height={height} className="block max-w-full overflow-visible text-xs" aria-hidden="true">
        {ticks.map((t) => (
          <g key={t}>
            <line x1={margin.left} x2={right} y1={y(t)} y2={y(t)} className="stroke-border" />
            <text x={margin.left - 8} y={y(t)} dy="0.32em" textAnchor="end" className="fill-muted-foreground tabular-nums">
              {axisNumber(t, top)}
            </text>
          </g>
        ))}
        {timeTicks(from, to, Math.max(2, Math.floor((right - margin.left) / 70))).map((t) => (
          <text key={t.time} x={x(t.time)} y={height - 6} textAnchor="middle" className="fill-muted-foreground tabular-nums">
            {t.label}
          </text>
        ))}
        {shown.map((l) => (
          <line
            key={l}
            x1={margin.left}
            x2={right}
            y1={y(l)}
            y2={y(l)}
            strokeWidth="1.5"
            strokeDasharray="6 4"
            className="stroke-muted-foreground"
          />
        ))}
        {segments(points, step).map((s) => (
          <g key={s[0]![0]}>
            <path d={`${path(s)}L${x(s.at(-1)![0])} ${bottom}L${x(s[0]![0])} ${bottom}Z`} className="fill-chart opacity-10" />
            {/* The last bit gives a single point a visible dot. */}
            <path d={`${path(s)}h0.01`} fill="none" strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" className="stroke-chart" />
          </g>
        ))}
        {/* On top of the data, with an edge in the color of the page. */}
        {shown.map((l) => (
          <text
            key={l}
            x={margin.left + 6}
            y={y(l) - 5}
            strokeWidth="4"
            paintOrder="stroke"
            className="fill-foreground stroke-background"
          >
            Alert above {formatNumber(l)}
          </text>
        ))}
        {point && (
          <g>
            <line x1={x(point[0])} x2={x(point[0])} y1={margin.top} y2={bottom} className="stroke-muted-foreground" />
            <circle cx={x(point[0])} cy={y(point[1])} r="5" strokeWidth="2" className="fill-chart stroke-background" />
          </g>
        )}
      </svg>
      {point && (
        <div
          className="pointer-events-none absolute top-0 z-10 rounded-md border border-input bg-popover px-2.5 py-1.5 whitespace-nowrap text-popover-foreground shadow-lg"
          style={x(point[0]) > width / 2 ? { right: width - x(point[0]) + 12 } : { left: x(point[0]) + 12 }}
        >
          <span className="block font-semibold tabular-nums">{formatNumber(point[1])} behind</span>
          <span className="block text-xs text-muted-foreground tabular-nums">{formatTime(point[0]).slice(0, 16)}</span>
        </div>
      )}
    </div>
  )
}
