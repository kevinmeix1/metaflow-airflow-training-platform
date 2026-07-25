import { History } from "lucide-react"
import { StatusBadge, eventTone } from "./status-badge"
import { events } from "@/lib/data"

const statusLabel: Record<string, string> = {
  success: "Succeeded",
  failed: "Failed",
  started: "Running",
}

export function EventsTimeline() {
  return (
    <section className="rounded-xl border border-border bg-card p-5 sm:p-6">
      <div className="flex items-center gap-3">
        <span className="flex size-9 items-center justify-center rounded-lg bg-accent text-accent-foreground">
          <History className="size-5" aria-hidden="true" />
        </span>
        <div>
          <h2 className="text-lg font-semibold">Recent activity</h2>
          <p className="text-sm text-muted-foreground">The latest orchestration steps, newest first</p>
        </div>
      </div>

      <ul className="mt-5 flex flex-col">
        {events.map((event, i) => (
          <li
            key={`${event.runId}-${event.task}-${i}`}
            className="flex items-center justify-between gap-3 border-t border-border py-3 first:border-t-0"
          >
            <div className="flex min-w-0 items-center gap-3">
              <StatusBadge tone={eventTone(event.status)} label={statusLabel[event.status]} />
              <div className="min-w-0">
                <p className="truncate text-sm font-medium capitalize">{event.task}</p>
                <p className="truncate text-xs text-muted-foreground">
                  <span className="font-mono">{event.date}</span> · run{" "}
                  <span className="font-mono">{event.runId}</span>
                </p>
              </div>
            </div>
            <span className="shrink-0 font-mono text-xs text-muted-foreground">{event.time}</span>
          </li>
        ))}
      </ul>
    </section>
  )
}
