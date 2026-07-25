import { LineChart } from "lucide-react"
import { StatusBadge } from "./status-badge"
import { modelRuns } from "@/lib/data"

export function ModelRuns() {
  const worstMape = Math.max(...modelRuns.map((r) => r.mape))

  return (
    <section className="rounded-xl border border-border bg-card p-5 sm:p-6">
      <div className="flex items-center gap-3">
        <span className="flex size-9 items-center justify-center rounded-lg bg-accent text-accent-foreground">
          <LineChart className="size-5" aria-hidden="true" />
        </span>
        <div>
          <h2 className="text-lg font-semibold">Model quality</h2>
          <p className="text-sm text-muted-foreground">Each day&apos;s trained model and its error scores</p>
        </div>
      </div>

      <div className="mt-5 overflow-x-auto">
        <table className="w-full text-sm">
          <thead>
            <tr className="text-left text-xs uppercase tracking-wide text-muted-foreground">
              <th className="pb-3 pr-4 font-medium">Date</th>
              <th className="pb-3 pr-4 font-medium">Model</th>
              <th className="pb-3 pr-4 font-medium">Quality gate</th>
              <th className="pb-3 pr-4 font-medium">RMSE</th>
              <th className="pb-3 font-medium">Error rate (MAPE)</th>
            </tr>
          </thead>
          <tbody>
            {modelRuns.map((run) => {
              const pct = Math.round((run.mape / worstMape) * 100)
              return (
                <tr key={run.date} className="border-t border-border">
                  <td className="py-3 pr-4 font-mono text-xs text-muted-foreground">{run.date}</td>
                  <td className="py-3 pr-4 font-medium">{run.model}</td>
                  <td className="py-3 pr-4">
                    <StatusBadge
                      tone={run.gatesPassed ? "success" : "danger"}
                      label={run.gatesPassed ? "Passed" : "Failed"}
                    />
                  </td>
                  <td className="py-3 pr-4 tabular-nums">{run.rmse.toFixed(2)}</td>
                  <td className="py-3">
                    <div className="flex items-center gap-2">
                      <div className="h-1.5 w-16 overflow-hidden rounded-full bg-muted">
                        <div
                          className="h-full rounded-full bg-primary"
                          style={{ width: `${pct}%` }}
                        />
                      </div>
                      <span className="tabular-nums text-xs text-muted-foreground">
                        {(run.mape * 100).toFixed(1)}%
                      </span>
                    </div>
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </section>
  )
}
