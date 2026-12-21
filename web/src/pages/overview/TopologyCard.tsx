import { CircleAlert, TriangleAlert } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { Link } from "react-router";
import type { HealthLevel } from "@/api/client";
import { useAlerts, useDiagnoses, useTopology } from "@/api/queries";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { formatDuration, formatRate } from "@/lib/format";
import { healthLabels } from "@/lib/health";
import {
  groupID,
  layoutTopology,
  nodeHeight,
  type MapEdge,
  type MapLayout,
  type MapNode,
} from "@/lib/topology";
import { PipelineList } from "@/pages/overview/PipelineList";
import type { Tone } from "@/lib/pipelines";
import { cn } from "@/lib/utils";
import { useEnvironmentPath } from "@/lib/useEnvironment";

/** A node's health when it is not healthy, and the titles of its reasons. */
interface Diagnosed {
  level: HealthLevel;
  reasons: string[];
}

/** An edge's colour, by how its hop is doing. */
const edgeStroke: Record<Tone, string> = {
  ok: "stroke-[var(--chart-1)]",
  behind: "stroke-amber-500",
  problem: "stroke-destructive",
  idle: "stroke-muted-foreground/50",
};

/** The narrowest the map draws; on phones it scrolls sideways within the card. */
const minWidth = 640;

const lagText = (seconds: number) =>
  seconds < 60 ? "caught up" : `${formatDuration(seconds)} behind`;

/**
 * The live topology map: producers and source tables, the topics they write
 * and the consumer groups and warehouse tables that read them, with the
 * bytes flowing between them and how far behind each reader is; above it,
 * the pipelines from source tables to warehouse tables in words. Pointing
 * at a node picks out its edges.
 */
export function TopologyCard({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const topology = useTopology();
  const alerts = useAlerts();
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [focused, setFocused] = useState<string | null>(null);
  useEffect(() => {
    const element = box.current;
    if (!element) {
      return;
    }
    const observer = new ResizeObserver(([entry]) => {
      setWidth(Math.max(minWidth, Math.floor(entry?.contentRect.width ?? 0)));
    });
    observer.observe(element);
    return () => {
      observer.disconnect();
    };
  }, []);
  const layout =
    topology.data && width > 0
      ? layoutTopology(topology.data, width, { rate: formatRate, lag: lagText })
      : undefined;
  const alerted = new Set(
    (alerts.data ?? []).flatMap((alert) =>
      alert.consumerGroup === undefined ? [] : [groupID(alert.consumerGroup)],
    ),
  );
  // Each topic's and group's health, with the titles of the diagnoses
  // behind it for pointing at it, where they are in.
  const diagnoses = useDiagnoses();
  const titles = new Map((diagnoses.data?.diagnoses ?? []).map((d) => [d.id, d.title]));
  const diagnosed = (node: MapNode): Diagnosed | undefined => {
    const health =
      node.kind === "topic"
        ? topology.data?.topics.find((t) => t.name === node.label)?.health
        : node.kind === "group"
          ? topology.data?.groups.find((g) => g.name === node.label)?.health
          : undefined;
    if (!health || health.level === "healthy") {
      return undefined;
    }
    return { level: health.level, reasons: health.diagnoses.flatMap((id) => titles.get(id) ?? []) };
  };
  return (
    // The getting started guide links here.
    <Card id="data-flow" className="scroll-mt-6">
      <CardHeader>
        <CardTitle>
          <h2>Data flow</h2>
        </CardTitle>
        <CardDescription>
          What writes each topic and what reads it: producers and the tables of your Postgres
          sources, consumer groups and the warehouse tables of your Snowflake destinations, with the
          traffic of the last 5 minutes. Producers show once they report their own metrics, as
          clients of Kafka 3.7 and newer do.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-3 text-sm">
        {topology.isPending && <p className="text-muted-foreground">Loading the map</p>}
        {topology.isError && <p className="text-destructive">{topology.error.message}</p>}
        {topology.data && topology.data.pipelines.length > 0 && (
          <PipelineList pipelines={topology.data.pipelines} />
        )}
        <div ref={box} className="relative -mx-1 overflow-x-auto px-1">
          {layout && layout.nodes.length === 0 && topology.data?.pipelines.length === 0 && (
            <NothingFlows path={envPath} admin={admin} />
          )}
          {layout && layout.nodes.length > 0 && (
            <TopologyMap
              layout={layout}
              focused={focused}
              alerted={alerted}
              diagnosed={diagnosed}
              onFocus={setFocused}
            />
          )}
        </div>
        {layout && (layout.idleTopics > 0 || layout.moreTopics > 0) && (
          <p className="text-xs text-muted-foreground">
            {[
              layout.moreTopics > 0 &&
                `${String(layout.moreTopics)} quieter topic${layout.moreTopics === 1 ? "" : "s"} left out`,
              layout.idleTopics > 0 &&
                `${String(layout.idleTopics)} topic${layout.idleTopics === 1 ? "" : "s"} without traffic left out`,
            ]
              .filter(Boolean)
              .join("; ")}
            .
          </p>
        )}
      </CardContent>
    </Card>
  );
}

/**
 * What an empty map says: where to start, for an app that writes, which is
 * a source, and for one that reads. Members see the sources, whose page
 * says whom to ask for one.
 */
export function NothingFlows({ path, admin }: { path: (page: string) => string; admin: boolean }) {
  const link = "text-foreground underline underline-offset-4";
  return (
    <p className="text-muted-foreground">
      Nothing flows yet. Once clients produce and consume, they show here. For an app that writes,{" "}
      <Link to={path(admin ? "/sources/new" : "/sources")} className={link}>
        {admin ? "add a source" : "see the sources"}
      </Link>
      . For one that reads,{" "}
      <Link to={path("/connect")} className={link}>
        connect it
      </Link>
      .
    </p>
  );
}

function TopologyMap({
  layout,
  focused,
  alerted,
  diagnosed,
  onFocus,
}: {
  layout: MapLayout;
  focused: string | null;
  alerted: Set<string>;
  diagnosed: (node: MapNode) => Diagnosed | undefined;
  onFocus: (id: string | null) => void;
}) {
  const maxRate = Math.max(...layout.edges.map((edge) => edge.bytesPerSecond ?? 0), 1);
  const near = (edge: MapEdge) => focused === null || edge.from === focused || edge.to === focused;
  const linked = new Set(
    layout.edges
      .filter((edge) => focused !== null && near(edge))
      .flatMap((edge) => [edge.from, edge.to]),
  );
  return (
    <div
      role="group"
      aria-label="Topology map"
      className="relative"
      style={{ width: layout.width, height: layout.height }}
    >
      <svg
        aria-hidden
        className="absolute inset-0 overflow-visible"
        width={layout.width}
        height={layout.height}
      >
        {layout.edges.map((edge) => {
          const rate = edge.bytesPerSecond ?? 0;
          const share = Math.log10(1 + rate) / Math.log10(1 + maxRate);
          return (
            <path
              key={edge.id}
              d={edge.path}
              fill="none"
              strokeLinecap="round"
              className={cn(
                "transition-opacity",
                edgeStroke[edge.tone ?? "ok"],
                rate > 0 && edge.tone !== "idle" && "motion-safe:animate-flow",
                !near(edge) && "opacity-15",
              )}
              strokeWidth={1.5 + 3.5 * share}
              strokeDasharray={rate > 0 && edge.tone !== "idle" ? "6 6" : "2 6"}
              style={
                rate > 0 ? { animationDuration: `${(2.4 - 1.6 * share).toFixed(2)}s` } : undefined
              }
            />
          );
        })}
      </svg>
      {layout.nodes.map((node) => (
        <MapNodeBox
          key={node.id}
          node={node}
          dim={focused !== null && node.id !== focused && !linked.has(node.id)}
          alerted={alerted.has(node.id)}
          diagnosed={diagnosed(node)}
          onFocus={onFocus}
        />
      ))}
    </div>
  );
}

function MapNodeBox({
  node,
  dim,
  alerted,
  diagnosed,
  onFocus,
}: {
  node: MapNode;
  dim: boolean;
  alerted: boolean;
  /** The node's health when not healthy: a mark, and the reasons on hover. */
  diagnosed: Diagnosed | undefined;
  onFocus: (id: string | null) => void;
}) {
  const critical = diagnosed?.level === "atRisk";
  const Mark = critical ? CircleAlert : TriangleAlert;
  const envPath = useEnvironmentPath();
  const className = cn(
    "absolute flex flex-col justify-center rounded-lg border bg-card px-2.5 text-left transition-opacity",
    (node.kind === "unreported" || node.tone === "idle") && "border-dashed",
    node.tone === "behind" && "border-amber-500/60",
    (alerted || node.tone === "problem") && "border-destructive/60 bg-destructive/5",
    dim && "opacity-40",
  );
  const style = { left: node.x, top: node.y, width: node.width, height: nodeHeight };
  const events = {
    onMouseEnter: () => {
      onFocus(node.id);
    },
    onMouseLeave: () => {
      onFocus(null);
    },
    onFocus: () => {
      onFocus(node.id);
    },
    onBlur: () => {
      onFocus(null);
    },
  };
  const content = (
    <>
      <span className="flex min-w-0 items-center gap-1">
        <span
          className={cn(
            "truncate text-xs font-medium",
            node.kind === "unreported" && "text-muted-foreground",
          )}
        >
          {node.label}
        </span>
        {diagnosed && (
          <Mark
            role="img"
            aria-label={healthLabels[diagnosed.level]}
            className={cn(
              "size-3 shrink-0",
              critical ? "text-destructive" : "text-amber-600 dark:text-amber-500",
            )}
          />
        )}
      </span>
      <span
        className={cn(
          "truncate text-[0.7rem] text-muted-foreground",
          node.tone === "behind" && "text-amber-600 dark:text-amber-500",
          (alerted || node.tone === "problem") && "text-destructive",
        )}
      >
        {node.detail}
      </span>
    </>
  );
  const title = [node.title ?? `${node.label}: ${node.detail}`, ...(diagnosed?.reasons ?? [])].join(
    "\n",
  );
  if (node.to) {
    return (
      <Link
        to={envPath(node.to)}
        title={title}
        className={cn(className, "hover:bg-muted/60")}
        style={style}
        {...events}
      >
        {content}
      </Link>
    );
  }
  return (
    <div
      title={title}
      className={className}
      style={style}
      onMouseEnter={events.onMouseEnter}
      onMouseLeave={events.onMouseLeave}
    >
      {content}
    </div>
  );
}
