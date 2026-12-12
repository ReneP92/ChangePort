import { useState } from "react";
import { Link } from "react-router";
import type { Alert, ConsumerGroupLag } from "@/api/client";
import { useAlerts, useConsumerGroups } from "@/api/queries";
import { HealthBadge, HealthHeader } from "@/components/HealthBadge";
import { NameCell } from "@/components/NameCell";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Sparkline } from "@/components/Sparkline";
import { breakable, nameBreaks } from "@/lib/breakable";
import { formatDuration, formatLag } from "@/lib/format";
import { worstFirst } from "@/lib/health";
import { cn } from "@/lib/utils";
import { alertsAbout } from "@/lib/alerts";
import { AlertBadge } from "@/pages/alerts/ActiveAlerts";
import { useEnvironmentPath } from "@/lib/useEnvironment";

const hour = 60 * 60 * 1000;

/** How far behind each consumer group is on each topic it reads. */
export function ConsumerGroupsCard() {
  const groups = useConsumerGroups();
  const alerts = useAlerts();
  const [byHealth, setByHealth] = useState(false);
  const rows = byHealth
    ? [...(groups.data ?? [])].sort((a, b) => worstFirst(a.health?.level, b.health?.level))
    : (groups.data ?? []);
  // Every sparkline spans the same hour, up to the newest point, so that
  // they line up. Without any points, no sparkline is drawn.
  const end = Math.max(
    ...(groups.data ?? []).flatMap((group) =>
      group.history.map((point) => new Date(point.time).getTime()),
    ),
    0,
  );
  return (
    <Card id="consumer-groups" className="scroll-mt-4">
      <CardHeader>
        <CardTitle>
          <h2>Consumer groups</h2>
        </CardTitle>
        <CardDescription>
          How far behind each group is: the age of the oldest message it has not consumed yet.
        </CardDescription>
      </CardHeader>
      <CardContent className="text-sm">
        {groups.isPending && <p className="text-muted-foreground">Loading consumer groups</p>}
        {groups.isError && <p className="text-destructive">{groups.error.message}</p>}
        {groups.data?.length === 0 && (
          <p className="text-muted-foreground">No consumer group has committed offsets yet.</p>
        )}
        {groups.data && groups.data.length > 0 && (
          // Wide tables scroll sideways on phones instead of overflowing; relative
          // keeps what is positioned absolutely, such as screen-reader-only
          // headers, inside the scroll area too.
          <div className="relative -mx-1 overflow-x-auto px-1">
            <table className="w-full text-left whitespace-nowrap [&_td]:px-3 [&_td:first-child]:pl-0 [&_td:last-child]:pr-0 [&_th]:px-3 [&_th:first-child]:pl-0 [&_th:last-child]:pr-0">
              <thead className="border-b text-muted-foreground">
                <tr>
                  <th className="py-2 font-medium">Group</th>
                  <HealthHeader
                    sorted={byHealth}
                    onToggle={() => {
                      setByHealth(!byHealth);
                    }}
                  />
                  <th className="py-2 font-medium">Topic</th>
                  <th className="py-2 font-medium">Lag</th>
                  <th className="py-2 text-right font-medium">Messages</th>
                  <th className="py-2 font-medium">Last hour</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((group) => (
                  <GroupRow
                    key={`${group.group}\u0000${group.topic}`}
                    group={group}
                    alerts={alertsAbout(alerts.data, {
                      topic: group.topic,
                      consumerGroup: group.group,
                    })}
                    start={end - hour}
                    end={end}
                  />
                ))}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}

function GroupRow({
  group,
  alerts,
  start,
  end,
}: {
  group: ConsumerGroupLag;
  alerts: Alert[];
  start: number;
  end: number;
}) {
  const envPath = useEnvironmentPath();
  const caughtUp = group.lagMessages === 0;
  const points = group.history.map((point) => ({
    time: new Date(point.time).getTime(),
    value: point.value,
  }));
  const highest = Math.max(...points.map((point) => point.value), 0);
  return (
    <tr className="border-b last:border-0">
      <NameCell className="font-medium">
        <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
          <Link
            to={envPath(`/consumer-groups/${encodeURIComponent(group.group)}`)}
            className="underline-offset-4 hover:underline"
            aria-label={group.group}
          >
            {breakable(group.group, nameBreaks)}
          </Link>
          <AlertBadge alerts={alerts} />
        </span>
      </NameCell>
      <td className="py-2">
        <HealthBadge health={group.health} />
      </td>
      <NameCell>
        <Link
          to={envPath(`/topics/${encodeURIComponent(group.topic)}`)}
          className="underline-offset-4 hover:underline"
          aria-label={group.topic}
        >
          {breakable(group.topic, nameBreaks)}
        </Link>
      </NameCell>
      <td className={cn("py-2", caughtUp ? "text-muted-foreground" : "font-medium")}>
        {formatLag(group.lagSeconds, group.lagMessages, group.capped)}
      </td>
      <td className="py-2 text-right tabular-nums">{group.lagMessages.toLocaleString()}</td>
      <td className="py-1.5">
        {points.length < 2 ? (
          <span className="text-muted-foreground">–</span>
        ) : (
          <Sparkline
            points={points}
            start={start}
            end={end}
            label={
              highest === 0
                ? "Caught up throughout the last hour"
                : `Lag over the last hour, at most ${formatDuration(highest)}`
            }
          />
        )}
      </td>
    </tr>
  );
}
