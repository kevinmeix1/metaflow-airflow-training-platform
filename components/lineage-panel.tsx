import { GitFork, ArrowRight } from "lucide-react"
import { assetCatalog, lineage } from "@/lib/data"

export function LineagePanel() {
  return (
    <section className="rounded-xl border border-border bg-card p-5 sm:p-6">
      <div className="flex items-center gap-3">
        <span className="flex size-9 items-center justify-center rounded-lg bg-accent text-accent-foreground">
          <GitFork className="size-5" aria-hidden="true" />
        </span>
        <div>
          <h2 className="text-lg font-semibold">Data lineage</h2>
          <p className="text-sm text-muted-foreground">What each dataset feeds into downstream</p>
        </div>
      </div>

      <div className="mt-5 grid grid-cols-2 gap-3">
        <div className="rounded-lg border border-border bg-background p-4">
          <p className="text-xs text-muted-foreground">Tracked assets</p>
          <p className="mt-1 text-xl font-bold">{assetCatalog.assets}</p>
        </div>
        <div className="rounded-lg border border-border bg-background p-4">
          <p className="text-xs text-muted-foreground">Lineage edges</p>
          <p className="mt-1 text-xl font-bold">{assetCatalog.lineageEdges}</p>
        </div>
      </div>

      <ul className="mt-4 flex flex-col gap-3">
        {lineage.map((edge) => (
          <li key={edge.asset} className="rounded-lg border border-border bg-background p-4">
            <p className="text-sm font-semibold capitalize">{edge.asset}</p>
            <div className="mt-2 flex flex-wrap items-center gap-2">
              {edge.downstream.map((d) => (
                <span
                  key={d}
                  className="inline-flex items-center gap-1.5 rounded-full bg-muted px-2.5 py-1 text-xs text-muted-foreground"
                >
                  <ArrowRight className="size-3" aria-hidden="true" />
                  <span className="capitalize">{d}</span>
                </span>
              ))}
            </div>
          </li>
        ))}
      </ul>
    </section>
  )
}
