import { CircleCheckBig, TriangleAlert, CalendarClock, Clock } from "lucide-react"
import type { LucideIcon } from "lucide-react"
import { summary } from "@/lib/data"

type Stat = {
  label: string
  value: string
  hint: string
  icon: LucideIcon
  tone: "success" | "danger" | "neutral"
}

const toneRing: Record<Stat["tone"], string> = {
  success: "bg-accent text-accent-foreground",
  danger: "bg-danger/10 text-danger",
  neutral: "bg-muted text-muted-foreground",
}

export function SummaryStats() {
  const stats: Stat[] = [
    {
      label: "Successful partitions",
      value: String(summary.successfulPartitions),
      hint: "Days trained and validated cleanly",
      icon: CircleCheckBig,
      tone: "success",
    },
    {
      label: "Failed runs",
      value: String(summary.failedRuns),
      hint: "Recovered on the next backfill",
      icon: TriangleAlert,
      tone: summary.failedRuns > 0 ? "danger" : "neutral",
    },
    {
      label: "Latest partition",
      value: summary.latestPartition,
      hint: summary.cadence,
      icon: CalendarClock,
      tone: "neutral",
    },
    {
      label: "Schedule window",
      value: "6 days",
      hint: summary.scheduleWindow,
      icon: Clock,
      tone: "neutral",
    },
  ]

  return (
    <section aria-label="Summary" className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
      {stats.map((stat) => {
        const Icon = stat.icon
        return (
          <div key={stat.label} className="rounded-xl border border-border bg-card p-5">
            <div className="flex items-center justify-between gap-3">
              <span className="text-sm text-muted-foreground">{stat.label}</span>
              <span className={`flex size-8 items-center justify-center rounded-lg ${toneRing[stat.tone]}`}>
                <Icon className="size-4" aria-hidden="true" />
              </span>
            </div>
            <p className="mt-3 text-2xl font-bold tracking-tight">{stat.value}</p>
            <p className="mt-1 text-xs text-muted-foreground">{stat.hint}</p>
          </div>
        )
      })}
    </section>
  )
}
