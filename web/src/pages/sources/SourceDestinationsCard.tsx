import { Link } from "react-router";
import { errorText, type CustomSource, type Destination } from "@/api/client";
import { useDestinations } from "@/api/queries";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { destinationsOf, messageStop } from "@/lib/customSources";
import { tableAnchor } from "@/lib/pipelines";
import { useEnvironmentPath } from "@/lib/useEnvironment";
import { DestinationBadge } from "@/pages/destinations/DestinationBadge";

/**
 * The Snowflake destinations of a custom source, each with its tables
 * stopped at a message the source's program wrote that breaks the rules,
 * since the program most likely needs fixing; and for admins the way to
 * add one.
 */
export function SourceDestinationsCard({
  source,
  admin,
}: {
  source: CustomSource;
  admin: boolean;
}) {
  const envPath = useEnvironmentPath();
  const destinations = useDestinations();
  const mine = destinationsOf(destinations.data, source);
  return (
    <Card id="destinations">
      <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-4">
        <div className="flex flex-col gap-1.5">
          <CardTitle>
            <h2>Snowflake destinations</h2>
          </CardTitle>
          <CardDescription>
            A destination lands each topic it delivers in a warehouse table of its own, a row for
            each key, from when the topic joined the source.
          </CardDescription>
        </div>
        {admin && !source.deleting && (
          <Button asChild size="sm" variant="outline">
            <Link to={envPath(`/destinations/new?source=${encodeURIComponent(source.name)}`)}>
              Add a Snowflake destination
            </Link>
          </Button>
        )}
      </CardHeader>
      <CardContent className="text-sm">
        {destinations.isPending && <p className="text-muted-foreground">Loading destinations</p>}
        {destinations.isError && (
          <p role="alert" className="text-destructive">
            {errorText(destinations.error)}
          </p>
        )}
        {destinations.data && mine.length === 0 && (
          <p className="text-muted-foreground">No destination lands its topics yet.</p>
        )}
        {mine.length > 0 && (
          <ul aria-label="Snowflake destinations" className="flex flex-col divide-y">
            {mine.map((destination) => (
              <DestinationItem key={destination.name} destination={destination} />
            ))}
          </ul>
        )}
      </CardContent>
    </Card>
  );
}

function DestinationItem({ destination }: { destination: Destination }) {
  const envPath = useEnvironmentPath();
  const page = envPath(`/destinations/${encodeURIComponent(destination.name)}`);
  const stopped = destination.tables.flatMap((table) => {
    const stop = messageStop(table);
    return stop ? [{ table, ...stop }] : [];
  });
  const topics = destination.tables.length;
  return (
    <li className="flex flex-col gap-2 py-2.5 first:pt-0 last:pb-0">
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <span className="min-w-0 [overflow-wrap:anywhere]">
          <Link to={page} className="font-medium underline-offset-4 hover:underline">
            {destination.name}
          </Link>
          <span className="text-muted-foreground">
            {" "}
            · {topics === 1 ? "1 topic" : `${String(topics)} topics`} into{" "}
            <code className="text-foreground">
              {destination.database}.{destination.schema}
            </code>
          </span>
        </span>
        <DestinationBadge destination={destination} />
      </div>
      {stopped.map(({ table, copy, message }) => (
        <div
          key={`${table.name}${copy ? "/resync" : ""}`}
          className="flex flex-col items-start gap-1 rounded-md border border-destructive/30 bg-destructive/5 p-3"
        >
          <p className="leading-snug [overflow-wrap:anywhere] text-destructive">
            {copy ? `Topic ${table.name}'s resync waits.` : `Topic ${table.name} stopped.`}{" "}
            {message}
          </p>
          <p className="leading-snug text-muted-foreground">
            Fix what wrote it, then skip the message on{" "}
            <Link
              to={`${page}#${tableAnchor(table.schema, table.name)}`}
              className="font-medium text-foreground underline underline-offset-4"
            >
              the destination&apos;s page
            </Link>
            .
          </p>
        </div>
      ))}
    </li>
  );
}
