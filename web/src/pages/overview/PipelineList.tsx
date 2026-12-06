import { useState } from "react";
import { Link } from "react-router";
import type { TopologyPipeline } from "@/api/client";
import { Button } from "@/components/ui/button";
import { formatPerSecond, pipelineRows, type Tone, tableLabel } from "@/lib/pipelines";
import { cn } from "@/lib/utils";
import { useEnvironmentPath } from "@/lib/useEnvironment";

/** The most rows the list shows before it is opened up. */
export const shownPipelines = 5;

/** A status's colour, by how its hop is doing. */
const toneText: Record<Tone, string> = {
  ok: "text-muted-foreground",
  behind: "text-amber-600 dark:text-amber-500",
  problem: "text-destructive",
  idle: "text-muted-foreground",
};

/**
 * The customer's pipelines in plain language, from each source table to its
 * warehouse tables, those held up first, each with how far behind it is or
 * where it is held up, and a link to that table's status; the Kafka terms
 * follow on a second line.
 */
export function PipelineList({ pipelines }: { pipelines: TopologyPipeline[] }) {
  const envPath = useEnvironmentPath();
  const [all, setAll] = useState(false);
  const rows = pipelineRows(pipelines);
  const shown = all ? rows : rows.slice(0, shownPipelines);
  return (
    <div className="flex flex-col gap-2">
      <ul aria-label="Pipelines" className="flex flex-col divide-y">
        {shown.map(({ key, pipeline: p, warehouse: w, status, to }) => {
          const heldAtSource = to.startsWith("/sources/");
          return (
            <li key={key} className="flex flex-col gap-0.5 py-2 first:pt-0 last:pb-0">
              <div className="flex items-baseline justify-between gap-4">
                <p className="min-w-0 flex-1 [overflow-wrap:anywhere]">
                  <span className="font-medium">{tableLabel(p)}</span> table{" "}
                  {w ? (
                    <>
                      to <span className="font-medium">{w.name}</span> in Snowflake
                    </>
                  ) : (
                    "into Kafka"
                  )}
                  , <span className={cn(toneText[status.tone])}>{status.text}</span>
                </p>
                <Link
                  to={envPath(to)}
                  className="shrink-0 text-xs text-muted-foreground underline-offset-4 hover:text-foreground hover:underline"
                >
                  {heldAtSource ? "Source status" : "Table status"}
                </Link>
              </div>
              {!heldAtSource &&
                w?.message &&
                (status.tone === "problem" || status.tone === "idle") && (
                  <p className={cn("text-xs [overflow-wrap:anywhere]", toneText[status.tone])}>
                    {w.message}
                  </p>
                )}
              <p className="text-xs text-muted-foreground [overflow-wrap:anywhere]">
                Source {p.source}, topic <code>{p.topic}</code>,{" "}
                {formatPerSecond(p.changesPerSecond, "change")}
                {w &&
                  `; destination ${w.destination}, ${formatPerSecond(w.rowsPerSecond, "row")} merged`}
              </p>
            </li>
          );
        })}
      </ul>
      {rows.length > shownPipelines && (
        <Button
          variant="ghost"
          size="sm"
          className="self-start text-muted-foreground"
          aria-expanded={all}
          onClick={() => {
            setAll(!all);
          }}
        >
          {all ? "Show fewer pipelines" : `Show all ${String(rows.length)} pipelines`}
        </Button>
      )}
    </div>
  );
}
