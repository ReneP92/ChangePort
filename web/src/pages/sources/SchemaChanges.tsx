import { Link } from "react-router";
import {
  errorText,
  type SchemaChangeNotice,
  type SchemaChangeRef,
  type SchemaChangesAcknowledgement,
} from "@/api/client";
import { useAcknowledgeSchemaChanges, useConsumerGroups } from "@/api/queries";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { formatAgo } from "@/lib/format";
import { useEnvironmentPath } from "@/lib/useEnvironment";
import { cn } from "@/lib/utils";

/**
 * The schema changes to acknowledge of a Postgres source's table or a custom source's topic,
 * each acknowledging its own.
 */
export function SchemaChanges({
  source,
  target,
  name,
  topic,
  changes = [],
  admin,
}: {
  source: string;
  /** What the acknowledgement names: the table, or the topic. */
  target: Omit<SchemaChangesAcknowledgement, "changes">;
  /** The table's or topic's name, for people. */
  name: string;
  topic: string;
  changes: SchemaChangeNotice[] | undefined;
  admin: boolean;
}) {
  const envPath = useEnvironmentPath();
  const acknowledge = useAcknowledgeSchemaChanges(source);
  // The groups that read the topic matter only next to changes.
  const groups = useConsumerGroups(30_000, changes.length > 0);
  return (
    <SchemaChangeNotices
      name={name}
      changes={changes}
      readers={groups.data
        ?.filter((group) => group.topic === topic)
        .map((group) => ({
          group: group.group,
          href: envPath(`/consumer-groups/${encodeURIComponent(group.group)}`),
        }))}
      readersError={groups.isError ? errorText(groups.error) : undefined}
      onAcknowledge={
        admin
          ? (seen) => {
              acknowledge.mutate({ ...target, changes: seen });
            }
          : undefined
      }
      acknowledging={acknowledge.isPending}
      error={acknowledge.isError ? errorText(acknowledge.error) : undefined}
    />
  );
}

/**
 * Schema changes that can hurt a topic's consumers and no admin acknowledged, with the
 * consumer groups that read the topic, which should decode each message with the schema it was
 * written with. Admins acknowledge the changes shown, and only those.
 */
export function SchemaChangeNotices({
  name,
  changes,
  readers,
  readersError,
  onAcknowledge,
  acknowledging = false,
  error,
}: {
  /** The table's or topic's name, for people. */
  name: string;
  changes: SchemaChangeNotice[];
  /** The groups that read the topic, or undefined while loading. */
  readers: { group: string; href: string }[] | undefined;
  /** Why the groups could not be listed. */
  readersError?: string | undefined;
  /** Acknowledges the changes, for admins. */
  onAcknowledge?: ((changes: SchemaChangeRef[]) => void) | undefined;
  acknowledging?: boolean;
  error?: string | undefined;
}) {
  if (changes.length === 0) {
    return null;
  }
  const harmful = changes.some((change) => change.severity !== "Caution");
  return (
    <section
      aria-label={`Schema changes of ${name}`}
      className={cn(
        "flex flex-col gap-3 rounded-lg border p-3 sm:col-span-2",
        harmful ? "border-destructive/40 bg-destructive/5" : "bg-muted/40",
      )}
    >
      <ul className="flex flex-col gap-2.5">
        {changes.map((change) => (
          <li
            key={`${change.part}-${String(change.version)}`}
            className="grid items-start gap-1 sm:grid-cols-[5.5rem_minmax(0,1fr)] sm:gap-3"
          >
            <Badge
              variant={change.severity === "Caution" ? "outline" : "destructive"}
              className="mt-0.5"
            >
              {change.severity}
            </Badge>
            <span className="leading-snug [overflow-wrap:anywhere]">
              {change.message}{" "}
              <time dateTime={change.at} className="whitespace-nowrap text-muted-foreground">
                {formatAgo(change.at)}
              </time>
            </span>
          </li>
        ))}
      </ul>
      <p className="leading-snug text-muted-foreground">
        {readersError !== undefined ? (
          `Changeport cannot list the consumer groups that read the topic: ${readersError}`
        ) : readers === undefined ? (
          "Looking for the consumer groups that read the topic."
        ) : readers.length === 0 ? (
          "No consumer group reads the topic yet."
        ) : (
          <>
            Read by{" "}
            {readers.map((reader, i) => (
              <span key={reader.group}>
                {i > 0 && ", "}
                <Link
                  to={reader.href}
                  className="font-medium text-foreground underline-offset-4 [overflow-wrap:anywhere] hover:underline"
                >
                  {reader.group}
                </Link>
              </span>
            ))}
            . Check that each decodes a message with the schema it was written with.
          </>
        )}
      </p>
      {onAcknowledge ? (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
          <Button
            size="sm"
            variant="outline"
            disabled={acknowledging}
            onClick={() => {
              onAcknowledge(changes.map(({ part, version }) => ({ part, version })));
            }}
          >
            {acknowledging ? "Acknowledging" : "Acknowledge"}
          </Button>
          {error ? (
            <span role="alert" className="text-destructive">
              {error}
            </span>
          ) : (
            <span className="text-muted-foreground">
              Once the apps that read the topic handle these changes. They no longer alert then.
            </span>
          )}
        </div>
      ) : (
        <p className="text-muted-foreground">
          An admin acknowledges them once the apps that read the topic handle them.
        </p>
      )}
    </section>
  );
}
