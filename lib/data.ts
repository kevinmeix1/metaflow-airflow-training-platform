// Demo data mirrored from the local training orchestration run
// (src/training_orchestration_platform + `make demo`).
// This powers the read-only observability dashboard.

export type Health = "pass" | "fail"

export type ModelRun = {
  date: string
  model: string
  gatesPassed: boolean
  rmse: number
  mape: number
}

export type EventStatus = "success" | "failed" | "started"

export type OrchestrationEvent = {
  date: string
  task: string
  status: EventStatus
  runId: string
  time: string
}

export type LineageEdge = {
  asset: string
  downstream: string[]
}

export const summary = {
  successfulPartitions: 6,
  failedRuns: 1,
  latestPartition: "2026-06-06",
  latestHealth: "pass" as Health,
  scheduleWindow: "2026-06-01 → 2026-06-06",
  cadence: "Daily @ 02:00 UTC",
}

export const modelRuns: ModelRun[] = [
  { date: "2026-06-01", model: "demand v06-01", gatesPassed: true, rmse: 3.7739, mape: 0.1159 },
  { date: "2026-06-02", model: "demand v06-02", gatesPassed: true, rmse: 4.4853, mape: 0.13 },
  { date: "2026-06-03", model: "demand v06-03", gatesPassed: true, rmse: 4.1267, mape: 0.138 },
  { date: "2026-06-04", model: "demand v06-04", gatesPassed: true, rmse: 4.5146, mape: 0.1453 },
  { date: "2026-06-05", model: "demand v06-05", gatesPassed: true, rmse: 5.0883, mape: 0.1586 },
  { date: "2026-06-06", model: "demand v06-06", gatesPassed: true, rmse: 4.0647, mape: 0.1128 },
]

export const events: OrchestrationEvent[] = [
  { date: "2026-06-06", task: "pipeline", status: "failed", runId: "a4c027", time: "02:16" },
  { date: "2026-06-06", task: "validate", status: "failed", runId: "a4c027", time: "02:16" },
  { date: "2026-06-06", task: "validate", status: "started", runId: "a4c027", time: "02:16" },
  { date: "2026-06-06", task: "extract", status: "success", runId: "a4c027", time: "02:16" },
  { date: "2026-06-06", task: "pipeline", status: "success", runId: "6f31d2", time: "02:18" },
  { date: "2026-06-06", task: "train", status: "success", runId: "6f31d2", time: "02:18" },
  { date: "2026-06-05", task: "pipeline", status: "success", runId: "81bf91", time: "02:16" },
  { date: "2026-06-05", task: "train", status: "success", runId: "81bf91", time: "02:16" },
  { date: "2026-06-05", task: "train", status: "started", runId: "81bf91", time: "02:16" },
  { date: "2026-06-05", task: "validate", status: "success", runId: "81bf91", time: "02:16" },
  { date: "2026-06-05", task: "validate", status: "started", runId: "81bf91", time: "02:16" },
  { date: "2026-06-04", task: "pipeline", status: "success", runId: "3ad9e1", time: "02:15" },
  { date: "2026-06-04", task: "train", status: "success", runId: "3ad9e1", time: "02:15" },
  { date: "2026-06-03", task: "pipeline", status: "success", runId: "b72c48", time: "02:14" },
]

export const capacityPlan = {
  workloads: 3,
  waves: 1,
  queue: "demand training",
  skippedEarlier: 3,
  skippedPartitions: ["2026-06-04", "2026-06-05", "2026-06-06"],
}

export const assetCatalog = {
  assets: 3,
  lineageEdges: 5,
  latestModelPartition: "2026-06-06",
  failedDagRuns: 1,
}

export const lineage: LineageEdge[] = [
  { asset: "daily demand partition", downstream: ["daily demand model", "training feature set"] },
  { asset: "daily demand model", downstream: ["forecast serving artifact", "model registry entry"] },
  { asset: "forecast serving artifact", downstream: ["inference gateway route"] },
]
