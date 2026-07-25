import { CheckCircle2, XCircle, Loader2 } from "lucide-react"

type Tone = "success" | "danger" | "neutral"

const toneStyles: Record<Tone, string> = {
  success: "bg-accent text-accent-foreground",
  danger: "bg-danger/10 text-danger",
  neutral: "bg-muted text-muted-foreground",
}

export function StatusBadge({
  tone,
  label,
  icon = true,
}: {
  tone: Tone
  label: string
  icon?: boolean
}) {
  const Icon = tone === "success" ? CheckCircle2 : tone === "danger" ? XCircle : Loader2
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-semibold ${toneStyles[tone]}`}
    >
      {icon ? <Icon className="size-3.5" aria-hidden="true" /> : null}
      {label}
    </span>
  )
}

export function eventTone(status: "success" | "failed" | "started"): Tone {
  if (status === "success") return "success"
  if (status === "failed") return "danger"
  return "neutral"
}
