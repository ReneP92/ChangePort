import type { Topology, TopologyPipeline, TopologyWarehouseTable } from "@/api/client";
import {
  formatPerSecond,
  sourceHop,
  tableLabel,
  type Tone,
  warehouseHop,
  warehouseTablePath,
} from "@/lib/pipelines";

/** What a node of the map stands for. */
export type NodeKind =
  "producer" | "unreported" | "sourceTable" | "topic" | "group" | "warehouseTable";

/** A node of the map, placed: its column, and its box in pixels. */
export interface MapNode {
  id: string;
  kind: NodeKind;
  label: string;
  /** What the node's second line says, such as its traffic. */
  detail: string;
  /** More than the node has room for, for pointing at it. */
  title?: string;
  x: number;
  y: number;
  width: number;
  /** The rate through the node, in bytes per second. */
  bytesPerSecond: number;
  /** How the node is doing, when it is not simply flowing. */
  tone?: Tone;
  /** The page the node leads to, within the environment. */
  to?: string;
}

/** An edge of the map, from a node's right side to another's left. */
export interface MapEdge {
  id: string;
  from: string;
  to: string;
  /** The bytes per second along it, if known. */
  bytesPerSecond?: number;
  /** How the hop is doing, when it is not simply flowing. */
  tone?: Tone;
  path: string;
}

export interface MapLayout {
  nodes: MapNode[];
  edges: MapEdge[];
  width: number;
  height: number;
  /** How many topics without traffic or clients were left out. */
  idleTopics: number;
  /** How many topics with traffic were left out, past the map's limit. */
  moreTopics: number;
}

export const nodeHeight = 44;
const rowGap = 12;
const columnGap = 72;
/** The most topics the map shows, the busiest first. */
export const maxTopics = 40;
export const unreportedID = "unreported";

/** The id of a node, apart from producers', which are their own. */
export const topicID = (name: string) => `topic:${name}`;
export const groupID = (name: string) => `group:${name}`;
export const sourceTableID = (p: TopologyPipeline) => `source:${p.topic}`;
export const warehouseTableID = (p: TopologyPipeline, w: TopologyWarehouseTable) =>
  `warehouse:${w.destination}/${p.schema}.${p.table}`;

/** A node of the first or last column, and the topics it writes or reads. */
interface Placed {
  id: string;
  topics: string[];
}

/**
 * Lays the topology out in three columns, what writes the topics, the
 * topics, and what reads them. The customer's own clients come first,
 * ordered so that edges cross little: the topics by traffic, the producers
 * and groups by where their topics are, then the topics again by where
 * their producers and groups are. Below them all, each pipeline of a
 * Postgres source has rows of its own, so that it reads across: its source
 * table, its topic and its first warehouse table on one row, and any more
 * warehouse tables on the rows below.
 */
export function layoutTopology(
  topology: Topology,
  width: number,
  format: { rate: (bytes: number) => string; lag: (seconds: number) => string },
): MapLayout {
  const columnWidth = (width - 2 * columnGap) / 3;
  const reads = topology.reads;
  const writes = topology.writes;
  const unreported = topology.topics.filter((t) => t.unreportedBytesInPerSecond > 0);

  // Topics with traffic, clients or a pipeline, the busiest first, up to
  // the limit.
  const connected = new Set([
    ...writes.map((w) => w.topic),
    ...reads.map((r) => r.topic),
    ...topology.pipelines.map((p) => p.topic),
  ]);
  const active = topology.topics.filter(
    (t) => connected.has(t.name) || t.bytesInPerSecond > 0 || t.bytesOutPerSecond > 0,
  );
  active.sort(
    (a, b) =>
      b.bytesInPerSecond + b.bytesOutPerSecond - (a.bytesInPerSecond + a.bytesOutPerSecond) ||
      a.name.localeCompare(b.name),
  );
  const topics = active.slice(0, maxTopics);
  const shown = new Set(topics.map((t) => t.name));
  const pipelines = topology.pipelines.filter((p) => shown.has(p.topic));
  const pipelineTopics = new Set(pipelines.map((p) => p.topic));
  // The topics of the customer's own clients, apart from the pipelines'.
  let topicOrder = topics.map((t) => t.name).filter((name) => !pipelineTopics.has(name));
  const position = (names: string[]) => {
    const at = names.map((n) => topicOrder.indexOf(n)).filter((i) => i >= 0);
    return at.length === 0 ? Infinity : at.reduce((sum, i) => sum + i, 0) / at.length;
  };
  const byPosition = (placed: Placed[]) =>
    placed.sort((a, b) => position(a.topics) - position(b.topics) || a.id.localeCompare(b.id));

  const producerTopics = new Map<string, string[]>();
  for (const w of writes.filter((w) => shown.has(w.topic))) {
    producerTopics.set(w.producer, [...(producerTopics.get(w.producer) ?? []), w.topic]);
  }
  const groupTopics = new Map<string, string[]>();
  for (const r of reads.filter((r) => shown.has(r.topic))) {
    groupTopics.set(r.group, [...(groupTopics.get(r.group) ?? []), r.topic]);
  }
  const producers = byPosition(
    topology.producers
      .filter((p) => producerTopics.has(p.id))
      .map((p) => ({ id: p.id, topics: producerTopics.get(p.id) ?? [] })),
  );
  // Groups with members show even before they commit, below the others,
  // as do groups that read only pipelines' topics.
  const groupByName = new Map(topology.groups.map((group) => [group.name, group]));
  const groups = byPosition(
    topology.groups
      .filter((group) => groupTopics.has(group.name) || group.members > 0)
      .map((group) => ({ id: groupID(group.name), topics: groupTopics.get(group.name) ?? [] })),
  );

  // The clients' topics again, by the average place of their producers and
  // groups.
  const topicNeighbours = new Map<string, number[]>();
  for (const column of [producers, groups]) {
    column.forEach((placed, row) => {
      for (const name of placed.topics) {
        topicNeighbours.set(name, [...(topicNeighbours.get(name) ?? []), row]);
      }
    });
  }
  const neighbourPosition = (name: string) => {
    const at = topicNeighbours.get(name) ?? [];
    return at.length === 0 ? Infinity : at.reduce((sum, i) => sum + i, 0) / at.length;
  };
  topicOrder = [...topicOrder].sort(
    (a, b) =>
      neighbourPosition(a) - neighbourPosition(b) || topicOrder.indexOf(a) - topicOrder.indexOf(b),
  );

  const nodes: MapNode[] = [];
  const place = (column: number, row: number) => ({
    x: column * (columnWidth + columnGap),
    y: row * (nodeHeight + rowGap),
    width: columnWidth,
  });
  producers.forEach(({ id }, row) => {
    const producer = topology.producers.find((p) => p.id === id);
    if (!producer) {
      return;
    }
    const label = producer.clientId || "(no client ID)";
    const rate = format.rate(producer.bytesPerSecond);
    nodes.push({
      id,
      kind: "producer",
      label,
      bytesPerSecond: producer.bytesPerSecond,
      ...place(0, row),
      ...(producer.source === undefined
        ? { detail: `${producer.principal.replace(/^User:/, "")}, ${rate}` }
        : {
            detail: `Source ${producer.source}, ${rate}`,
            title: `${label}, a program of custom source ${producer.source}: ${rate}`,
            to: `/sources/${encodeURIComponent(producer.source)}`,
          }),
    });
  });
  const shownUnreported = unreported.filter((t) => shown.has(t.name));
  if (shownUnreported.length > 0) {
    const total = shownUnreported.reduce((sum, t) => sum + t.unreportedBytesInPerSecond, 0);
    nodes.push({
      id: unreportedID,
      kind: "unreported",
      label: "Clients without telemetry",
      detail: format.rate(total),
      bytesPerSecond: total,
      ...place(0, producers.length),
    });
  }
  const topicNode = (name: string, row: number) => {
    const t = topics.find((topic) => topic.name === name);
    if (!t) {
      return;
    }
    nodes.push({
      id: topicID(name),
      kind: "topic",
      label: name,
      detail: `${format.rate(t.bytesInPerSecond)} in, ${format.rate(t.bytesOutPerSecond)} out`,
      bytesPerSecond: t.bytesInPerSecond,
      to: `/topics/${encodeURIComponent(name)}`,
      ...place(1, row),
    });
  };
  topicOrder.forEach(topicNode);
  groups.forEach(({ id }, row) => {
    const name = id.slice(groupID("").length);
    const group = groupByName.get(name) ?? { name, members: 0 };
    const lag = group.lagSeconds;
    const members = `${String(group.members)} member${group.members === 1 ? "" : "s"}`;
    nodes.push({
      id,
      kind: "group",
      label: name,
      detail: lag === undefined ? `${members}, no offsets yet` : `${members}, ${format.lag(lag)}`,
      bytesPerSecond: 0,
      ...(lag !== undefined && lag >= 60 ? { tone: "behind" as const } : {}),
      to: `/consumer-groups/${encodeURIComponent(name)}`,
      ...place(2, row),
    });
  });

  // The pipelines, each on rows of its own below the clients'.
  let row = Math.max(
    producers.length + (shownUnreported.length > 0 ? 1 : 0),
    topicOrder.length,
    groups.length,
  );
  for (const p of pipelines) {
    const hop = sourceHop(p);
    const changes = formatPerSecond(p.changesPerSecond, "change");
    nodes.push({
      id: sourceTableID(p),
      kind: "sourceTable",
      label: tableLabel(p),
      detail: hop.tone === "ok" ? `${changes}, ${hop.text}` : hop.text,
      title: `${tableLabel(p)} table of Postgres source ${p.source}: ${hop.text}, ${changes} into topic ${p.topic}`,
      bytesPerSecond: p.bytesPerSecond,
      ...(hop.tone === "ok" ? {} : { tone: hop.tone }),
      to: `/sources/${encodeURIComponent(p.source)}`,
      ...place(0, row),
    });
    topicNode(p.topic, row);
    p.warehouseTables.forEach((w, i) => {
      const hop = warehouseHop(w);
      const rows = formatPerSecond(w.rowsPerSecond, "row");
      nodes.push({
        id: warehouseTableID(p, w),
        kind: "warehouseTable",
        label: w.name,
        detail: `${w.destination}, ${hop.short ?? hop.text}`,
        title: `${w.name} in Snowflake, destination ${w.destination}: ${hop.text}, ${rows} merged from topic ${p.topic}${w.message ? `\n${w.message}` : ""}`,
        bytesPerSecond: w.bytesPerSecond,
        ...(hop.tone === "ok" ? {} : { tone: hop.tone }),
        to: warehouseTablePath(p, w),
        ...place(2, row + i),
      });
    });
    row += Math.max(1, p.warehouseTables.length);
  }

  const byID = new Map(nodes.map((node) => [node.id, node]));
  const path = (from: MapNode, to: MapNode) => {
    const x1 = from.x + from.width;
    const y1 = from.y + nodeHeight / 2;
    const x2 = to.x;
    const y2 = to.y + nodeHeight / 2;
    const mid = (x1 + x2) / 2;
    return `M${x1.toFixed(1)},${y1.toFixed(1)} C${mid.toFixed(1)},${y1.toFixed(1)} ${mid.toFixed(1)},${y2.toFixed(1)} ${x2.toFixed(1)},${y2.toFixed(1)}`;
  };
  const edges: MapEdge[] = [];
  const edge = (from: string, to: string, extra: Partial<MapEdge>) => {
    const a = byID.get(from);
    const b = byID.get(to);
    if (a && b) {
      edges.push({ id: `${from}->${to}`, from, to, path: path(a, b), ...extra });
    }
  };
  for (const w of writes) {
    edge(w.producer, topicID(w.topic), { bytesPerSecond: w.bytesPerSecond });
  }
  for (const p of pipelines) {
    const tone = sourceHop(p).tone;
    edge(sourceTableID(p), topicID(p.topic), {
      bytesPerSecond: p.bytesPerSecond,
      ...(tone === "ok" ? {} : { tone }),
    });
  }
  for (const t of shownUnreported) {
    edge(unreportedID, topicID(t.name), { bytesPerSecond: t.unreportedBytesInPerSecond });
  }
  for (const r of reads) {
    edge(topicID(r.topic), groupID(r.group), {
      ...(r.bytesPerSecond === undefined ? {} : { bytesPerSecond: r.bytesPerSecond }),
      ...(r.lagSeconds >= 60 ? { tone: "behind" as const } : {}),
    });
  }
  for (const p of pipelines) {
    for (const w of p.warehouseTables) {
      const tone = warehouseHop(w).tone;
      edge(topicID(p.topic), warehouseTableID(p, w), {
        bytesPerSecond: w.bytesPerSecond,
        ...(tone === "ok" ? {} : { tone }),
      });
    }
  }
  const rows = Math.max(row, 1);
  return {
    nodes,
    edges,
    width,
    height: rows * nodeHeight + (rows - 1) * rowGap,
    idleTopics: topology.topics.length - active.length,
    moreTopics: active.length - topics.length,
  };
}
