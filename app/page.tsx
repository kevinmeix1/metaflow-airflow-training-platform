import { SiteHeader } from "@/components/site-header"
import { SummaryStats } from "@/components/summary-stats"
import { ModelRuns } from "@/components/model-runs"
import { EventsTimeline } from "@/components/events-timeline"
import { CapacityPanel } from "@/components/capacity-panel"
import { LineagePanel } from "@/components/lineage-panel"

export default function Page() {
  return (
    <div className="min-h-dvh">
      <SiteHeader />
      <main className="mx-auto flex max-w-6xl flex-col gap-6 px-5 py-8 sm:px-8">
        <SummaryStats />
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <div className="flex flex-col gap-6 lg:col-span-2">
            <ModelRuns />
            <EventsTimeline />
          </div>
          <div className="flex flex-col gap-6">
            <CapacityPanel />
            <LineagePanel />
          </div>
        </div>
        <footer className="border-t border-border pt-6 text-sm text-muted-foreground">
          Read-only observability view · Metaflow owns training, Airflow owns scheduling and
          backfills. Data reflects the local demo run.
        </footer>
      </main>
    </div>
  )
}
