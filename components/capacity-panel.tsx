import { Layers } from "lucide-react"
import { capacityPlan } from "@/lib/data"

export function CapacityPanel() {
  return (
    <section className="rounded-xl border border-border bg-card p-5 sm:p-6">
      <div className="flex items-center gap-3">
        <span className="flex size-9 items-center justify-center rounded-lg bg-accent text-accent-foreground">
          <Layers className="size-5" aria-hidden="true" />
        </span>
        <div>
          <h2 className="text-lg font-semibold">Backfill capacity</h2>
          <p className="text-sm text-muted-foreground">How the next backfill is planned</p>
        </div>
      </div>

      <div className="mt-5 grid grid-cols-2 gap-3">
        <div className="rounded-lg border border-border bg-background p-4">
          <p className="text-xs text-muted-foreground">Workloads</p>
          <p className="mt-1 text-xl font-bold">{capacityPlan.workloads}</p>
        </div>
        <div className="rounded-lg border border-border bg-background p-4">
          <p className="text-xs text-muted-foreground">Waves</p>
          <p className="mt-1 text-xl font-bold">{capacityPlan.waves}</p>
        </div>
      </div>

      <div className="mt-3 rounded-lg border border-border bg-background p-4">
        <p className="text-xs text-muted-foreground">Queue</p>
        <p className="mt-1 text-sm font-semibold capitalize">{capacityPlan.queue}</p>
      </div>

      <div className="mt-3 rounded-lg border border-border bg-background p-4">
        <p className="text-xs text-muted-foreground">Already up to date (skipped)</p>
        <div className="mt-2 flex flex-wrap gap-1.5">
          <span className="rounded-full bg-muted px-2.5 py-1 text-xs font-medium text-muted-foreground">
            +{capacityPlan.skippedEarlier} earlier
          </span>
          {capacityPlan.skippedPartitions.map((p) => (
            <span
              key={p}
              className="rounded-full bg-accent px-2.5 py-1 font-mono text-xs font-medium text-accent-foreground"
            >
              {p}
            </span>
          ))}
        </div>
      </div>
    </section>
  )
}
