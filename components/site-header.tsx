import { Activity, Workflow } from "lucide-react"
import { StatusBadge } from "./status-badge"
import { summary } from "@/lib/data"

export function SiteHeader() {
  const healthy = summary.latestHealth === "pass"
  return (
    <header className="border-b border-border bg-card">
      <div className="mx-auto flex max-w-6xl flex-col gap-6 px-5 py-8 sm:px-8 md:flex-row md:items-center md:justify-between">
        <div className="flex items-start gap-4">
          <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-primary text-primary-foreground">
            <Workflow className="size-6" aria-hidden="true" />
          </div>
          <div>
            <h1 className="text-balance text-2xl font-bold tracking-tight sm:text-3xl">
              Training Orchestration
            </h1>
            <p className="mt-1 max-w-xl text-pretty text-sm leading-relaxed text-muted-foreground">
              A clear, friendly view of your daily model training — what ran, how healthy it is,
              and where each dataset flows. Powered by Metaflow and Airflow.
            </p>
          </div>
        </div>

        <div className="flex items-center gap-3 rounded-xl border border-border bg-background px-4 py-3">
          <Activity className={`size-5 ${healthy ? "text-success" : "text-danger"}`} aria-hidden="true" />
          <div className="flex flex-col">
            <span className="text-xs text-muted-foreground">Pipeline health</span>
            <div className="mt-0.5">
              <StatusBadge
                tone={healthy ? "success" : "danger"}
                label={healthy ? "All systems healthy" : "Needs attention"}
              />
            </div>
          </div>
        </div>
      </div>
    </header>
  )
}
