import { Link } from "react-router";
import { errorText, type Destination } from "@/api/client";
import { useAlerts, useDestinations, useSources } from "@/api/queries";
import { NameCell } from "@/components/NameCell";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { breakable, nameBreaks } from "@/lib/breakable";
import { deliveryTone, shortDeliveryText, worstDelivery } from "@/lib/delivery";
import { toneText } from "@/lib/pipelines";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { cn } from "@/lib/utils";
import { CustomerArea } from "@/pages/CustomerArea";
import { aboutDestination } from "@/lib/alerts";
import { AlertBadge } from "@/pages/alerts/ActiveAlerts";
import { DestinationBadge } from "@/pages/destinations/DestinationBadge";

/** The customer's Snowflake destinations, and for admins adding one. */
export function Destinations() {
  return <CustomerArea>{(_, admin) => <DestinationList admin={admin} />}</CustomerArea>;
}

function DestinationList({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const crumbs = useEnvironmentCrumb();
  const destinations = useDestinations();
  const alerts = useAlerts();
  return (
    <Page
      crumbs={crumbs}
      title="Snowflake destinations"
      description="Each destination keeps the tables of a Postgres source, or the topics of a custom source, in your Snowflake account: a warehouse table for each, which every insert, update and delete is merged into."
      actions={
        admin &&
        destinations.data &&
        destinations.data.length > 0 && (
          <Button asChild size="sm">
            <Link to={envPath("/destinations/new")}>Add destination</Link>
          </Button>
        )
      }
    >
      <Card>
        <CardHeader>
          <CardTitle>
            <h2>Destinations</h2>
          </CardTitle>
          <CardDescription>
            Delivery says whether the tables have every change of their source, by the one that
            needs a look most.
          </CardDescription>
        </CardHeader>
        <CardContent className="text-sm">
          {destinations.isPending && <p className="text-muted-foreground">Loading destinations</p>}
          {destinations.isError && (
            <p role="alert" className="text-destructive">
              {errorText(destinations.error)}
            </p>
          )}
          {destinations.data?.length === 0 && <Empty admin={admin} />}
          {destinations.data && destinations.data.length > 0 && (
            // On phones the source and schema, which the destination's page
            // shows, make room, and the delivery goes under the status; a
            // table still too wide scrolls sideways.
            <div className="relative -mx-1 overflow-x-auto px-1">
              <table className="w-full text-left whitespace-nowrap [&_td]:px-3 [&_td:first-child]:pl-0 [&_td:last-child]:pr-0 [&_th]:px-3 [&_th:first-child]:pl-0 [&_th:last-child]:pr-0">
                <thead className="border-b text-muted-foreground">
                  <tr>
                    <th className="py-2 font-medium">Destination</th>
                    <th className="py-2 font-medium">Status</th>
                    <th className="py-2 font-medium max-sm:hidden">Delivery</th>
                    <th className="py-2 font-medium max-sm:hidden">Source</th>
                    <th className="py-2 font-medium max-sm:hidden">Lands in</th>
                    <th className="py-2 font-medium">Tables</th>
                  </tr>
                </thead>
                <tbody>
                  {destinations.data.map((destination) => {
                    const worst = worstDelivery(destination);
                    const delivery = worst && shortDeliveryText(worst);
                    const deliveryColor =
                      worst && deliveryTone[worst.state] === "behind" && toneText.behind;
                    return (
                      <tr key={destination.name} className="border-b last:border-0">
                        <NameCell className="font-medium">
                          <Link
                            to={envPath(`/destinations/${destination.name}`)}
                            className="underline-offset-4 hover:underline"
                            aria-label={destination.name}
                          >
                            {breakable(destination.name, nameBreaks)}
                          </Link>
                        </NameCell>
                        <td className="py-2">
                          <div className="flex items-center gap-1.5">
                            <DestinationBadge destination={destination} />
                            <AlertBadge
                              alerts={(alerts.data ?? []).filter(
                                aboutDestination(destination.name),
                              )}
                            />
                          </div>
                          {delivery && (
                            <div className={cn("mt-1 tabular-nums sm:hidden", deliveryColor)}>
                              {delivery}
                            </div>
                          )}
                        </td>
                        <td className={cn("py-2 tabular-nums max-sm:hidden", deliveryColor)}>
                          {delivery ?? "–"}
                        </td>
                        <NameCell
                          className="text-muted-foreground max-sm:hidden"
                          label={destination.source}
                        >
                          {breakable(destination.source, nameBreaks)}
                        </NameCell>
                        <NameCell
                          className="text-muted-foreground max-sm:hidden"
                          label={`${destination.database}.${destination.schema}`}
                        >
                          {breakable(`${destination.database}.${destination.schema}`, nameBreaks)}
                        </NameCell>
                        <td className="py-2">
                          <TableCount destination={destination} />
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>
    </Page>
  );
}

/** How many tables a destination delivers, and how many of them are stopped or refused. */
function TableCount({ destination }: { destination: Destination }) {
  const count = (state: "Stopped" | "Refused") =>
    destination.tables.filter((t) => t.state === state).length;
  const problems = [
    [count("Stopped"), "stopped"],
    [count("Refused"), "refused"],
  ]
    .filter(([n]) => n !== 0)
    .map(([n, what]) => `${String(n)} ${String(what)}`);
  return (
    <span className="tabular-nums">
      {destination.tables.length}
      {problems.length > 0 && <span className="text-destructive"> · {problems.join(", ")}</span>}
    </span>
  );
}

/** What a destination is for, and how to get one. */
function Empty({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const sources = useSources();
  const noSources = sources.data?.length === 0;
  return (
    <div className="flex flex-col items-start gap-4 py-2">
      <div className="flex max-w-prose flex-col gap-2">
        <p className="font-medium">There are no destinations yet.</p>
        <p className="leading-relaxed text-muted-foreground">
          A destination copies the tables of a Postgres source, or the topics of a custom source,
          into your Snowflake account and keeps them up to date, every few minutes or once a day,
          for analytics without querying production. Each lands as a warehouse table of its own,
          with deleted rows marked rather than removed.
        </p>
      </div>
      {!admin ? (
        <p className="text-muted-foreground">Ask an admin of your organization to add one.</p>
      ) : noSources ? (
        <div className="flex flex-col items-start gap-3">
          <p className="text-muted-foreground">
            A destination delivers a source&apos;s tables or topics, so add a source first.
          </p>
          <Button asChild size="sm" variant="outline">
            <Link to={envPath("/sources/new")}>Add source</Link>
          </Button>
        </div>
      ) : (
        <Button asChild size="sm">
          <Link to={envPath("/destinations/new")}>Add destination</Link>
        </Button>
      )}
    </div>
  );
}
