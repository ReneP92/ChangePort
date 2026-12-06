import type { TopologyPipeline, TopologyWarehouseTable } from "@/api/client";
import { formatDuration } from "@/lib/format";

/**
 * How a hop of a pipeline is doing: flowing, further behind than the
 * customer allows, in trouble, or not running, as when paused.
 */
export type Tone = "ok" | "behind" | "problem" | "idle";

/** A hop's state in words, and its tone. */
export interface Hop {
  text: string;
  tone: Tone;
}

const behindText = (seconds: number) =>
  seconds < 1 ? "under a second behind" : `${formatDuration(seconds)} behind`;

/** The table's name as people know it: orders, or sales.orders off public. */
export const tableLabel = (p: TopologyPipeline) =>
  p.schema === "public" ? p.table : `${p.schema}.${p.table}`;

/** The anchor of a table's row on its destination's page. */
export const tableAnchor = (schema: string, table: string) => `table-${schema}.${table}`;

/** The first hop, from the Postgres table into its topic. */
export function sourceHop(p: TopologyPipeline): Hop {
  switch (p.sourceState) {
    case "Failed":
      return { text: "source failed", tone: "problem" };
    case "Stopped":
      return { text: "source paused", tone: "idle" };
    case "Deleting":
      return { text: "source being deleted", tone: "idle" };
    case "Pending":
      return { text: "source starting", tone: "idle" };
    default:
  }
  if (p.snapshot === "Failed") {
    return { text: "copying its rows failed", tone: "problem" };
  }
  if (p.snapshot === "Pending") {
    return { text: "waiting to copy its rows", tone: "ok" };
  }
  if (p.snapshot === "Running") {
    return { text: "copying its rows", tone: "ok" };
  }
  if (p.sourceBehindSeconds === undefined) {
    return { text: "streaming", tone: "ok" };
  }
  return { text: behindText(p.sourceBehindSeconds), tone: p.sourceBehind ? "behind" : "ok" };
}

/** The second hop, from the topic into a warehouse table. */
export function warehouseHop(w: TopologyWarehouseTable): Hop {
  if (w.paused) {
    return { text: "destination paused", tone: "idle" };
  }
  switch (w.state) {
    case "Refused":
      return { text: "refused", tone: "problem" };
    case "Stopped":
      return { text: "stopped", tone: "problem" };
    case "Pending":
      return { text: "waiting", tone: "idle" };
    case "Creating":
      return { text: "creating its table", tone: "ok" };
    case "Loading":
      return { text: "loading first rows", tone: "ok" };
    default:
  }
  if (w.behindSeconds === undefined) {
    return { text: "merging", tone: "ok" };
  }
  return { text: behindText(w.behindSeconds), tone: w.behind ? "behind" : "ok" };
}

const severity: Record<Tone, number> = { ok: 0, idle: 1, behind: 2, problem: 3 };

/** One line of the pipelines' list: a table into one warehouse table, or into Kafka alone. */
export interface PipelineRow {
  key: string;
  pipeline: TopologyPipeline;
  warehouse?: TopologyWarehouseTable;
  /** How the pipeline is doing, from the hop it is held up at, if any. */
  status: Hop;
  /** Where to see the status: the table on its destination's page, or the source's. */
  to: string;
}

/**
 * The pipelines as rows, those held up first: a source table that is
 * delivered nowhere is a row of its own. A row's status is its first hop's
 * when that hop is not flowing, as nothing gets past it, and its last
 * hop's otherwise.
 */
export function pipelineRows(pipelines: TopologyPipeline[]): PipelineRow[] {
  const rows: PipelineRow[] = [];
  for (const p of pipelines) {
    const source = sourceHop(p);
    const sourcePath = `/sources/${encodeURIComponent(p.source)}`;
    if (p.warehouseTables.length === 0) {
      rows.push({ key: p.topic, pipeline: p, status: source, to: sourcePath });
      continue;
    }
    for (const w of p.warehouseTables) {
      const held = source.tone !== "ok";
      rows.push({
        key: `${p.topic}->${w.destination}`,
        pipeline: p,
        warehouse: w,
        status: held ? source : warehouseHop(w),
        to: held
          ? sourcePath
          : `/destinations/${encodeURIComponent(w.destination)}#${tableAnchor(p.schema, p.table)}`,
      });
    }
  }
  return rows
    .map((row, i) => ({ row, i }))
    .sort((a, b) => severity[b.row.status.tone] - severity[a.row.status.tone] || a.i - b.i)
    .map(({ row }) => row);
}

/** A count per second for people: 12 changes/s, or per minute below one a second. */
export function formatPerSecond(perSecond: number, unit: string): string {
  if (perSecond <= 0) {
    return `no ${unit}s`;
  }
  if (perSecond < 1) {
    const perMinute = Math.max(1, Math.round(perSecond * 60));
    return `${perMinute.toLocaleString("en-US")} ${unit}${perMinute === 1 ? "" : "s"}/min`;
  }
  const rounded = perSecond < 10 ? Math.round(perSecond * 10) / 10 : Math.round(perSecond);
  return `${rounded.toLocaleString("en-US")} ${unit}${rounded === 1 ? "" : "s"}/s`;
}
