import { errorText, type CustomSource } from "@/api/client";
import { Link } from "react-router";
import { useSources } from "@/api/queries";
import { NameCell } from "@/components/NameCell";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { breakable, nameBreaks } from "@/lib/breakable";
import { formatBytes } from "@/lib/format";
import { CustomerArea } from "@/pages/CustomerArea";
import { activitySummary, someTopics } from "@/lib/customSources";
import { useNow } from "@/lib/useNow";
import { CustomStatusBadge } from "@/pages/sources/CustomSourcePage";
import { PhaseBadge } from "@/pages/sources/PhaseBadge";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";

/** The customer's sources, Postgres and custom, and for admins adding one. */
export function Sources() {
  return <CustomerArea>{(_, admin) => <SourceList admin={admin} />}</CustomerArea>;
}

function SourceList({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const crumbs = useEnvironmentCrumb();
  const sources = useSources();
  const now = useNow();
  return (
    <Page
      crumbs={crumbs}
      title="Sources"
      description="A Postgres source streams each of its tables into a topic: its existing rows first, then every change. A custom source is your own program, writing its topics with schemas held to rules."
      actions={
        admin && (
          <Button asChild size="sm">
            <Link to={envPath("/sources/new")}>Add source</Link>
          </Button>
        )
      }
    >
      <Card>
        <CardHeader>
          <CardTitle>
            <h2>Sources</h2>
          </CardTitle>
          <CardDescription>
            The WAL a database keeps for a Postgres source grows while the source is paused or
            behind.
          </CardDescription>
        </CardHeader>
        <CardContent className="text-sm">
          {sources.isPending && <p className="text-muted-foreground">Loading sources</p>}
          {sources.isError && <p className="text-destructive">{errorText(sources.error)}</p>}
          {sources.data?.length === 0 && (
            <p className="text-muted-foreground">
              There are no sources yet.{" "}
              {admin
                ? "Add one to stream a Postgres database's tables into topics, or to give your own program a user of its own."
                : "Ask an admin of your organization to add one."}
            </p>
          )}
          {sources.data && sources.data.length > 0 && (
            // Wide tables scroll sideways on phones instead of overflowing.
            <div className="relative -mx-1 overflow-x-auto px-1">
              <table className="w-full text-left whitespace-nowrap [&_td]:px-3 [&_td:first-child]:pl-0 [&_td:last-child]:pr-0 [&_th]:px-3 [&_th:first-child]:pl-0 [&_th:last-child]:pr-0">
                <thead className="border-b text-muted-foreground">
                  <tr>
                    <th className="py-2 font-medium">Source</th>
                    <th className="py-2 font-medium">Kind</th>
                    <th className="py-2 font-medium">Status</th>
                    <th className="py-2 font-medium">Writes to</th>
                    <th className="py-2 text-right font-medium">Retained WAL</th>
                  </tr>
                </thead>
                <tbody>
                  {sources.data.map((source) => (
                    <tr key={source.name} className="border-b last:border-0">
                      <NameCell className="font-medium">
                        <Link
                          to={envPath(`/sources/${source.name}`)}
                          className="underline-offset-4 hover:underline"
                          aria-label={source.name}
                        >
                          {breakable(source.name, nameBreaks)}
                        </Link>
                      </NameCell>
                      <td className="py-2">{source.kind === "postgres" ? "Postgres" : "Custom"}</td>
                      <td className="py-2">
                        {source.kind === "postgres" ? (
                          <PhaseBadge source={source} />
                        ) : (
                          <span className="flex items-center gap-2">
                            <CustomStatusBadge source={source} />
                            <ActivitySummary source={source} now={now} />
                          </span>
                        )}
                      </td>
                      {source.kind === "postgres" ? (
                        <NameCell
                          className="text-muted-foreground"
                          label={`${tablesOf(source.tables.length)} of ${source.database} on ${source.host}`}
                        >
                          {tablesOf(source.tables.length)} of{" "}
                          {breakable(source.database, nameBreaks)} on{" "}
                          {breakable(source.host, nameBreaks)}
                        </NameCell>
                      ) : (
                        <CustomTopicsCell topics={source.topics.map((topic) => topic.name)} />
                      )}
                      <td className="py-2 text-right tabular-nums">
                        {source.kind === "postgres" && source.slot
                          ? formatBytes(source.slot.retainedWALBytes)
                          : "–"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>
    </Page>
  );
}

/** A ready custom source's rate while it writes, or how long it has been idle. */
function ActivitySummary({ source, now }: { source: CustomSource; now: number }) {
  const summary =
    source.reason === "Ready" && !source.deleting && source.activity
      ? activitySummary(source.activity, now)
      : null;
  return summary && <span className="text-muted-foreground tabular-nums">{summary}</span>;
}

function tablesOf(n: number) {
  return n === 1 ? "1 table" : `${String(n)} tables`;
}

/**
 * A custom source's first topics, and how many more it writes: the list
 * breaks between topics, and inside one only when it alone is too long.
 */
function CustomTopicsCell({ topics }: { topics: string[] }) {
  const { named, more } = someTopics(topics);
  const tail = more > 0 ? ` and ${String(more)} more` : "";
  return (
    <NameCell className="text-muted-foreground" label={named.join(", ") + tail}>
      {named.map((topic, i) => (
        <span key={topic}>
          <span className="inline-block max-w-full">{breakable(topic, nameBreaks)}</span>
          {i < named.length - 1 && ", "}
        </span>
      ))}
      {tail}
    </NameCell>
  );
}
