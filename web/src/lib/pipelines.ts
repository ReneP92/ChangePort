import type { TopologyPipeline, TopologyWarehouseTable } from "@/api/client";
import { deliveryText, lowerFirst, shortDeliveryText } from "@/lib/delivery";
import { formatDuration } from "@/lib/format";

/**
 * How a hop of a pipeline is doing: flowing, late or not reading its
 * source, in trouble, or not running, as when paused.
 */
export type Tone = "ok" | "behind" | "problem" | "idle";

/** A status's colour, by its tone. */
export const toneText: Record<Tone, string> = {
  ok: "text-muted-foreground",
  behind: "text-amber-700 dark:text-amber-500",
  problem: "text-destructive",
  idle: "text-muted-foreground",
};

/** A hop's state in words, and its tone. */
export interface Hop {
  text: string;
  /** The text in a few words, where it has no room, if it is longer. */
  short?: string;
  tone: Tone;
}

const behindText = (seconds: number) =>
  seconds < 1 ? "under a second behind" : `${formatDuration(seconds)} behind`;

/** The table's name as people know it: orders, or sales.orders off public. */
export const tableLabel = (p: TopologyPipeline) =>
  p.schema === "public" ? p.table : `${p.schema}.${p.table}`;

/**
 * The anchor of a table's row on its destination's page, encoded as a URL
 * keeps it, so that the page finds the row by the link's hash as it is.
 */
export const tableAnchor = (schema: string, table: string) =>
  `table-${encodeURIComponent(`${schema}.${table}`)}`;

/** The table's row on its destination's page. */
export const warehouseTablePath = (p: TopologyPipeline, w: TopologyWarehouseTable) =>
  `/destinations/${encodeURIComponent(w.destination)}#${tableAnchor(p.schema, p.table)}`;

/**
 * The first hop, from the Postgres table into its topic. The source's lag
 * is the whole source's, so a table it copies anew is behind with it.
 */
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
  const tone = p.sourceBehind ? "behind" : "ok";
  const behind =
    p.sourceBehindSeconds === undefined
      ? ""
      : p.sourceBehind
        ? `not reading for ${formatDuration(p.sourceBehindSeconds)}`
        : behindText(p.sourceBehindSeconds);
  const copying =
    p.snapshot === "Pending"
      ? "waiting to copy its rows"
      : p.snapshot === "Running"
        ? "copying its rows"
        : p.snapshot === "Verifying"
          ? "checking its copied rows"
          : undefined;
  if (copying !== undefined) {
    return { text: p.sourceBehind && behind ? `${copying}, ${behind}` : copying, tone };
  }
  return { text: behind || "streaming", tone };
}

/**
 * The second hop, from the topic into a warehouse table: until it merges,
 * what it does, and then whether it has every change of its source.
 */
export function warehouseHop(w: TopologyWarehouseTable, now: number = Date.now()): Hop {
  if (w.paused) {
    return { text: "destination paused", tone: "idle" };
  }
  const late = w.delivery?.state === "Late";
  const tone = late ? "behind" : "ok";
  switch (w.state) {
    case "Refused":
      return { text: "refused", tone: "problem" };
    case "Stopped":
      return { text: "stopped", tone: "problem" };
    case "Pending":
      return { text: "waiting", tone: late ? "behind" : "idle" };
    case "Creating":
      return { text: "creating its table", tone };
    case "Loading":
      return { text: "loading first rows", tone };
    default:
  }
  if (!w.delivery) {
    return { text: "merging", tone: "idle" };
  }
  // Pipelines are Postgres sources' alone, whose messages are changes.
  const delivery = deliveryText(w.delivery, "change", now);
  return {
    text: lowerFirst(delivery.text),
    short: lowerFirst(shortDeliveryText(w.delivery)),
    tone: delivery.tone,
  };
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
export function pipelineRows(
  pipelines: TopologyPipeline[],
  now: number = Date.now(),
): PipelineRow[] {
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
        status: held ? source : warehouseHop(w, now),
        to: held ? sourcePath : warehouseTablePath(p, w),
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
