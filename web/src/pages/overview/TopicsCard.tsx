import { useState } from "react";
import { Link } from "react-router";
import { useAlerts, useTopics } from "@/api/queries";
import { HealthBadge, HealthHeader } from "@/components/HealthBadge";
import { NameCell } from "@/components/NameCell";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { formatBytes, formatRate, formatRetention } from "@/lib/format";
import { alertsAbout } from "@/lib/alerts";
import { breakable, nameBreaks } from "@/lib/breakable";
import { AlertBadge } from "@/pages/alerts/ActiveAlerts";
import { CreateTopicDialog } from "@/pages/overview/CreateTopicDialog";
import { DeleteTopicDialog } from "@/pages/overview/DeleteTopicDialog";
import { worstFirst } from "@/lib/health";
import { useEnvironmentPath } from "@/lib/useEnvironment";

/** The topics with their settings, size and throughput. */
export function TopicsCard({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const topics = useTopics();
  const alerts = useAlerts();
  const [byHealth, setByHealth] = useState(false);
  const rows = byHealth
    ? [...(topics.data ?? [])].sort((a, b) => worstFirst(a.health?.level, b.health?.level))
    : (topics.data ?? []);
  return (
    <Card id="topics" className="scroll-mt-4">
      <CardHeader className="flex flex-row items-start justify-between gap-4">
        <div className="flex flex-col gap-1.5">
          <CardTitle>
            <h2>Topics</h2>
          </CardTitle>
          <CardDescription>
            Tiered topics keep their history in object storage and only recent data on the brokers.
          </CardDescription>
        </div>
        {admin && <CreateTopicDialog existing={topics.data?.map((topic) => topic.name) ?? []} />}
      </CardHeader>
      <CardContent className="text-sm">
        {topics.isPending && <p className="text-muted-foreground">Loading topics</p>}
        {topics.isError && <p className="text-destructive">{topics.error.message}</p>}
        {topics.data?.length === 0 && (
          <p className="text-muted-foreground">There are no topics yet.</p>
        )}
        {topics.data && topics.data.length > 0 && (
          // Wide tables scroll sideways on phones instead of overflowing; relative
          // keeps what is positioned absolutely, such as screen-reader-only
          // headers, inside the scroll area too.
          <div className="relative -mx-1 overflow-x-auto px-1">
            <table className="w-full text-left whitespace-nowrap [&_td]:px-2 xl:[&_td]:px-3 [&_td:first-child]:pl-0 [&_td:last-child]:pr-0 [&_th]:px-2 xl:[&_th]:px-3 [&_th:first-child]:pl-0 [&_th:last-child]:pr-0">
              <thead className="border-b text-muted-foreground">
                <tr>
                  <th className="py-2 font-medium">Topic</th>
                  <HealthHeader
                    sorted={byHealth}
                    onToggle={() => {
                      setByHealth(!byHealth);
                    }}
                  />
                  <th className="py-2 text-right font-medium">Partitions</th>
                  <th className="py-2 font-medium">Retention</th>
                  <th className="py-2 font-medium">Storage</th>
                  <th className="py-2 text-right font-medium">Size</th>
                  <th className="py-2 text-right font-medium">In</th>
                  <th className="py-2 text-right font-medium">Out</th>
                  {admin && (
                    <th className="py-2">
                      <span className="sr-only">Actions</span>
                    </th>
                  )}
                </tr>
              </thead>
              <tbody>
                {rows.map((topic) => (
                  <tr key={topic.name} className="border-b last:border-0">
                    <NameCell className="font-medium">
                      <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
                        <Link
                          to={envPath(`/topics/${encodeURIComponent(topic.name)}`)}
                          className="underline-offset-4 hover:underline"
                          aria-label={topic.name}
                        >
                          {breakable(topic.name, nameBreaks)}
                        </Link>
                        <AlertBadge alerts={alertsAbout(alerts.data, { topic: topic.name })} />
                        {topic.source && (
                          // No wider than the name's column, which it would widen.
                          <Badge variant="outline" className="max-w-40" asChild>
                            <Link
                              to={envPath(`/sources/${topic.source}`)}
                              title={`Postgres source ${topic.source} writes this topic`}
                            >
                              <span className="truncate">Source {topic.source}</span>
                            </Link>
                          </Badge>
                        )}
                      </span>
                    </NameCell>
                    <td className="py-2">
                      <HealthBadge health={topic.health} />
                    </td>
                    <td className="py-2 text-right tabular-nums">{topic.partitions}</td>
                    <td className="py-2">
                      {topic.cleanupPolicy.includes("compact")
                        ? "Compacted"
                        : formatRetention(topic.retentionMs)}
                    </td>
                    <td className="py-2">
                      {topic.tiered ? (
                        <Badge variant="secondary">Tiered</Badge>
                      ) : (
                        <span className="text-muted-foreground">Brokers only</span>
                      )}
                    </td>
                    <td
                      className="py-2 text-right tabular-nums"
                      title={sizeTitle(topic.localBytes, topic.remoteBytes)}
                    >
                      {topic.localBytes === undefined && topic.remoteBytes === undefined
                        ? "–"
                        : formatBytes((topic.localBytes ?? 0) + (topic.remoteBytes ?? 0))}
                    </td>
                    <td className="py-2 text-right tabular-nums">
                      {topic.bytesInPerSecond === undefined
                        ? "–"
                        : formatRate(topic.bytesInPerSecond)}
                    </td>
                    <td className="py-2 text-right tabular-nums">
                      {topic.bytesOutPerSecond === undefined
                        ? "–"
                        : formatRate(topic.bytesOutPerSecond)}
                    </td>
                    {admin && (
                      <td className="py-1 text-right">
                        {/* A source's topics go with its table, not on their own. */}
                        {!topic.source && <DeleteTopicDialog topic={topic.name} />}
                      </td>
                    )}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}

function sizeTitle(local: number | undefined, remote: number | undefined): string {
  return `${formatBytes(local ?? 0)} on the brokers, ${formatBytes(remote ?? 0)} in tiered storage`;
}
