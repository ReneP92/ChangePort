import { EllipsisIcon } from "lucide-react";
import { useEffect, useState } from "react";
import { Link, useLocation, useParams } from "react-router";
import {
  errorText,
  ApiError,
  type Destination,
  type DestinationOptions,
  type DestinationSQL,
  type DestinationTableStatus,
  type MessagePlace,
} from "@/api/client";
import {
  useChangeDestination,
  useCheckDestination,
  useDeleteDestination,
  useDestination,
  useDestinationOptions,
} from "@/api/queries";
import { Notice } from "@/components/Notice";
import { Page } from "@/components/Page";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { aboutDestination } from "@/lib/alerts";
import { deliveryText } from "@/lib/delivery";
import { formatAgo } from "@/lib/format";
import { tableAnchor, type Tone, toneText } from "@/lib/pipelines";
import { tableName } from "@/lib/tables";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { useNow } from "@/lib/useNow";
import { cn } from "@/lib/utils";
import { CustomerArea } from "@/pages/CustomerArea";
import { AlertsBanner } from "@/pages/alerts/ActiveAlerts";
import { ChangeTablesDialog } from "@/pages/destinations/ChangeTablesDialog";
import { DeleteDestinationDialog } from "@/pages/destinations/DeleteDestinationDialog";
import { DestinationBadge } from "@/pages/destinations/DestinationBadge";
import { resyncNote, settingUp, tableStates } from "@/pages/destinations/progress";
import { ResyncTableDialog } from "@/pages/destinations/ResyncTableDialog";
import { SkipMessageDialog } from "@/pages/destinations/SkipMessageDialog";
import { formatCredits } from "@/pages/destinations/wizard";
import { CheckList } from "@/pages/sources/CheckList";
import { EgressAddresses } from "@/pages/sources/EgressAddresses";
import { SqlBlock } from "@/pages/sources/SqlBlock";

/** One Snowflake destination: its tables' progress, its checks, and for admins its changes. */
export function DestinationPage() {
  return <CustomerArea>{(_, admin) => <DestinationDetails admin={admin} />}</CustomerArea>;
}

function DestinationDetails({ admin }: { admin: boolean }) {
  const envPath = useEnvironmentPath();
  const crumbs = [
    ...useEnvironmentCrumb(),
    { label: "Destinations", to: envPath("/destinations") },
  ];
  const { name = "" } = useParams();
  const destination = useDestination(name);
  const options = useDestinationOptions();
  // The page owns the deletion, so that its answer, what the destination
  // left in the account, shows even when a refresh finds it gone first.
  const remove = useDeleteDestination(name);
  if (remove.data) {
    return <Deleted name={name} cleanup={remove.data} crumbs={crumbs} />;
  }
  if (remove.isPending) {
    return <Notice title="Deleting" busy />;
  }
  if (destination.isPending || options.isPending) {
    return <Notice title="Loading" busy />;
  }
  if (destination.isError || options.isError) {
    const error = destination.error ?? options.error;
    const gone = error instanceof ApiError && error.status === 404;
    return (
      <Page
        crumbs={crumbs}
        title={gone ? `There is no destination ${name}` : "The console is unavailable"}
      >
        <p className="text-sm text-muted-foreground">
          {gone
            ? "It does not exist, or it has been deleted. Its warehouse tables, if any, stay in your account."
            : error?.message}
        </p>
      </Page>
    );
  }
  const d = destination.data;
  const deleting = d.deleting ?? false;
  const manage = admin && !deleting;
  return (
    <Page
      crumbs={crumbs}
      title={<span className="[overflow-wrap:anywhere]">{d.name}</span>}
      badge={<DestinationBadge destination={d} />}
      description={
        <span className="[overflow-wrap:anywhere]">
          {d.source}&apos;s {d.sourceKind === "custom" ? "topics" : "tables"} into {d.database}.
          {d.schema}, account {d.account}
        </span>
      }
    >
      <StatusNote destination={d} />
      <AlertsBanner about={aboutDestination(d.name)} />
      {settingUp(d) && !deleting && <SetupCard destination={d} admin={admin} />}
      <TablesCard destination={d} options={options.data} admin={manage} />
      <ChecksCard destination={d} admin={manage} />
      <DetailsCard destination={d} options={options.data} admin={manage} />
      {manage && <ManageCard destination={d} remove={remove} />}
    </Page>
  );
}

/** What the destination is doing, or waits for, in words. */
function StatusNote({ destination }: { destination: Destination }) {
  const failed = destination.phase === "Failed";
  return (
    <p
      role="status"
      className={cn(
        "rounded-lg border p-3 text-sm",
        failed ? "border-destructive/40 bg-destructive/5 text-destructive" : "bg-muted/40",
      )}
    >
      {destination.deleting
        ? "Being deleted. Its tables no longer catch up."
        : destination.state === "Stopped"
          ? "Paused. The source's topics keep its tables' changes for it, for as long as their retention allows, and it catches up when it resumes."
          : destination.message}
    </p>
  );
}

/** The way back to the setup, while the account has not passed the checks. */
function SetupCard({ destination, admin }: { destination: Destination; admin: boolean }) {
  const envPath = useEnvironmentPath();
  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-4">
        <div className="flex flex-col gap-1.5">
          <CardTitle>
            <h2>Finish setting up</h2>
          </CardTitle>
          <CardDescription>
            The destination starts once its account passes the checks: run the setup SQL in your
            Snowflake account, then check it.
          </CardDescription>
        </div>
        {admin && (
          <Button asChild size="sm">
            <Link to={envPath(`/destinations/${destination.name}/setup`)}>Continue setup</Link>
          </Button>
        )}
      </CardHeader>
    </Card>
  );
}

function TablesCard({
  destination,
  options,
  admin,
}: {
  destination: Destination;
  options: DestinationOptions;
  admin: boolean;
}) {
  const now = useNow();
  // The data flow map links to a table's row, which shows once the
  // destination is in.
  const { hash } = useLocation();
  useEffect(() => {
    if (hash) {
      document.getElementById(hash.slice(1))?.scrollIntoView({ block: "center" });
    }
  }, [hash]);
  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-4">
        <div className="flex min-w-0 flex-1 basis-64 flex-col gap-1.5">
          <CardTitle>
            <h2>Tables</h2>
          </CardTitle>
          <CardDescription>
            {destination.sourceKind === "custom"
              ? "Status says whether a table has every message of its topic, within a minute; latest change is when the newest message merged was written."
              : "Status says whether a table has every change of its source, within a minute; latest change is when the newest change merged was made in Postgres."}
          </CardDescription>
        </div>
        {admin && <ChangeTablesDialog destination={destination} max={options.maxTables} />}
      </CardHeader>
      <CardContent className="text-sm">
        <ul aria-label="Tables" className="flex flex-col divide-y">
          {destination.tables.map((table) => (
            <TableRow
              key={tableName(table)}
              table={table}
              highlighted={hash === `#${tableAnchor(table.schema, table.name)}`}
              now={now}
              destination={destination.name}
              admin={admin}
              deleting={destination.deleting ?? false}
            />
          ))}
        </ul>
      </CardContent>
    </Card>
  );
}

/**
 * A table's progress, its resync's, and for admins the way to resync it,
 * from its row's menu, or from the message that says it needs one.
 */
export function TableRow({
  table,
  now,
  destination = "",
  admin = false,
  deleting = false,
  highlighted = false,
}: {
  table: DestinationTableStatus;
  now: number;
  destination?: string;
  admin?: boolean;
  /** Whether the destination is being deleted, which skips nothing more. */
  deleting?: boolean;
  /** Whether the row is the one a link led to. */
  highlighted?: boolean;
}) {
  const [resyncing, setResyncing] = useState(false);
  const [skipping, setSkipping] = useState<{ at: MessagePlace; copy: boolean } | null>(null);
  const skipAt = (at: MessagePlace | undefined, copy: boolean) =>
    admin && table.skippable && at
      ? () => {
          setSkipping({ at, copy });
        }
      : undefined;
  const state = tableStates[table.state];
  const delivery =
    table.delivery && deliveryText(table.delivery, table.schema === "" ? "message" : "change", now);
  const canResync = admin && table.resyncable;
  const openResync = canResync
    ? () => {
        setResyncing(true);
      }
    : undefined;
  return (
    <li
      id={tableAnchor(table.schema, table.name)}
      aria-label={tableName(table)}
      aria-current={highlighted ? "location" : undefined}
      className={cn(
        "flex flex-col gap-2 py-3 first:pt-0 last:pb-0",
        highlighted && "-mx-2 rounded-md bg-muted/60 px-2 first:pt-3 last:pb-3",
      )}
    >
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <span className="min-w-0 font-medium [overflow-wrap:anywhere]">
          {tableName(table)}
          {table.warehouseTable && (
            <span className="font-normal text-muted-foreground">
              {" "}
              → <code className="text-foreground">{table.warehouseTable}</code>
            </span>
          )}
        </span>
        <span className="ml-auto flex items-baseline gap-2">
          {state.problem ? (
            <Badge variant="destructive">{state.label}</Badge>
          ) : (
            <span className="text-muted-foreground">{state.label}</span>
          )}
          {openResync && (
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="size-7 self-center"
                  aria-label={`Actions for ${tableName(table)}`}
                >
                  <EllipsisIcon />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onSelect={openResync}>Resync table…</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          )}
        </span>
      </div>
      <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 sm:flex sm:flex-wrap sm:gap-x-8">
        <Stat label="Rows merged" value={table.rowsMerged.toLocaleString("en-US")} />
        <Stat
          label="Latest change"
          value={table.latestChangeAt ? formatAgo(table.latestChangeAt, now) : "–"}
        />
        <Stat
          label="Status"
          value={delivery?.text ?? "–"}
          detail={delivery?.detail}
          tone={delivery?.tone}
          wide
        />
      </dl>
      {table.resync && (
        <ResyncNote
          table={table}
          now={now}
          onResync={openResync}
          onSkip={skipAt(table.resync.stoppedAt, true)}
          deleting={deleting}
        />
      )}
      {table.message && (
        <TableMessage
          table={table}
          onResync={openResync}
          onSkip={skipAt(table.stoppedAt, false)}
          deleting={deleting}
        />
      )}
      {canResync && (
        <ResyncTableDialog
          destination={destination}
          table={table}
          open={resyncing}
          onOpenChange={setResyncing}
        />
      )}
      {skipping && (
        <SkipMessageDialog
          destination={destination}
          table={table}
          at={skipping.at}
          copy={skipping.copy}
          open
          onOpenChange={(open) => {
            if (!open) {
              setSkipping(null);
            }
          }}
        />
      )}
    </li>
  );
}

/** How far the table's resync is; a failed one, with the way to try again. */
function ResyncNote({
  table,
  now,
  onResync,
  onSkip,
  deleting,
}: {
  table: DestinationTableStatus;
  now: number;
  onResync: (() => void) | undefined;
  onSkip: (() => void) | undefined;
  deleting: boolean;
}) {
  const resync = table.resync;
  if (!resync) {
    return null;
  }
  if (resync.state === "Copying" && resync.stoppedAt) {
    return (
      <div className="flex flex-col items-start gap-2 rounded-md border border-destructive/30 bg-destructive/5 p-3">
        <p className="leading-snug break-words text-destructive">{resyncNote(resync, now)}</p>
        <p className="leading-snug text-muted-foreground">
          The resync&apos;s copy waits at it, and the warehouse table keeps the rows it has: fix
          what wrote it, then skip it, and the copy goes on from the next one.
          {!onSkip && !deleting && skipNobody(table)}
        </p>
        {onSkip && (
          <Button size="sm" variant="outline" onClick={onSkip}>
            Skip this message
          </Button>
        )}
      </div>
    );
  }
  if (resync.state !== "Failed") {
    return (
      <p role="status" className="leading-snug text-muted-foreground">
        {resyncNote(resync, now)}
      </p>
    );
  }
  return (
    <div className="flex flex-col items-start gap-2 rounded-md border border-destructive/30 bg-destructive/5 p-3">
      <p className="leading-snug break-words text-destructive">{resyncNote(resync, now)}</p>
      <p className="leading-snug text-muted-foreground">
        The warehouse table keeps the rows it had; resyncing again starts over.
      </p>
      {onResync && (
        <Button size="sm" variant="outline" onClick={onResync}>
          Resync again
        </Button>
      )}
    </div>
  );
}

function Stat({
  label,
  value,
  detail,
  tone,
  wide = false,
}: {
  label: string;
  value: string;
  detail?: string | undefined;
  tone?: Tone | undefined;
  /** Whether it takes a line of its own, as its value can be a sentence. */
  wide?: boolean;
}) {
  return (
    <div className={cn("contents sm:flex sm:gap-2", wide && "sm:basis-full")}>
      <dt className="text-muted-foreground">{label}</dt>
      <dd className="tabular-nums">
        <span className={cn(tone === "behind" && toneText.behind)}>{value}</span>
        {detail && <span className="block text-muted-foreground">{detail}</span>}
      </dd>
    </div>
  );
}

/**
 * Why a table waits, or what to do about a table that is refused or
 * stopped: one whose changes the warehouse table cannot follow, or are
 * gone, needs a resync, which admins start from here; one stopped at a
 * message of a custom source's topic that breaks the rules waits for an
 * admin to skip it; the sink tries a stopped table again at each catch-up,
 * and the controller a refused one whenever the destination or its source
 * changes.
 */
function TableMessage({
  table,
  onResync,
  onSkip,
  deleting,
}: {
  table: DestinationTableStatus;
  onResync: (() => void) | undefined;
  onSkip: (() => void) | undefined;
  deleting: boolean;
}) {
  if (!tableStates[table.state].problem) {
    return <p className="leading-snug text-muted-foreground">{table.message}</p>;
  }
  if (table.state === "Stopped" && table.stoppedAt) {
    return (
      <div className="flex flex-col items-start gap-2 rounded-md border border-destructive/30 bg-destructive/5 p-3">
        <p className="leading-snug break-words text-destructive">{table.message}</p>
        <p className="leading-snug text-muted-foreground">
          The messages before it landed, and the table waits at it: fix what wrote it, then skip it,
          and the table resumes from the next one.
          {!onSkip && !deleting && skipNobody(table)}
        </p>
        {onSkip && (
          <Button size="sm" variant="outline" onClick={onSkip}>
            Skip this message
          </Button>
        )}
      </div>
    );
  }
  const resync = table.message?.toLowerCase().includes("resync the table") ?? false;
  const running = table.resync?.state === "Requested" || table.resync?.state === "Copying";
  return (
    <div className="flex flex-col items-start gap-2 rounded-md border border-destructive/30 bg-destructive/5 p-3">
      <p className="leading-snug break-words text-destructive">{table.message}</p>
      <p className="leading-snug text-muted-foreground">
        {resync
          ? running
            ? table.resync?.stoppedAt
              ? "The resync under way puts it right once the message its copy waits at is skipped. Until it is done, the warehouse table keeps the rows it has."
              : "The resync under way puts it right. Until it is done, the warehouse table keeps the rows it has."
            : "A resync copies the table anew from the source and replaces the warehouse table's rows. Until then, the warehouse table keeps the rows it has."
          : table.state === "Refused"
            ? "Changeport delivers the table once what the message says is put right."
            : "Changeport tries the table again at each catch-up."}
      </p>
      {resync && !running && onResync && (
        <Button size="sm" onClick={onResync}>
          Resync table
        </Button>
      )}
    </div>
  );
}

/** Why the viewer has no skip button: they are no admin, or the destination keeps no more skips. */
function skipNobody(table: DestinationTableStatus): string {
  return table.skippable
    ? " An admin of your organization can skip it."
    : " The destination has skipped as many messages as it keeps, so it skips no more: fix what writes the topic, then deliver it from another destination.";
}

function ChecksCard({ destination, admin }: { destination: Destination; admin: boolean }) {
  const check = useCheckDestination(destination.name);
  const checks = destination.checks;
  const paused = destination.state === "Stopped";
  let description: string;
  if (destination.checking) {
    description = "Checking the account now.";
  } else if (checks) {
    description = `Changeport signed in as ${destination.user} and checked the account ${formatAgo(checks.checkedAt)}.`;
  } else if (paused) {
    description =
      "A paused destination is not checked; Changeport checks the account once it resumes.";
  } else {
    description = destination.publicKey
      ? "Changeport checks the account shortly."
      : "Changeport checks the account once the destination has its key.";
  }
  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-start justify-between gap-4">
        <div className="flex flex-col gap-1.5">
          <CardTitle>
            <h2>Checks</h2>
          </CardTitle>
          <CardDescription>{description}</CardDescription>
        </div>
        {/* Once the setup is done, as the setup has its own. */}
        {admin && !paused && !settingUp(destination) && checks && !checks.ok && (
          <Button
            size="sm"
            variant="outline"
            disabled={check.isPending || destination.checking}
            onClick={() => {
              check.mutate();
            }}
          >
            {check.isPending || destination.checking ? "Checking" : "Check again"}
          </Button>
        )}
      </CardHeader>
      {(checks || check.error) && (
        <CardContent className="flex flex-col gap-3">
          {checks && <CheckList report={checks} label="Checks" />}
          {check.error && (
            <p role="alert" className="text-sm text-destructive">
              {errorText(check.error)}
            </p>
          )}
        </CardContent>
      )}
    </Card>
  );
}

const detailsGrid =
  "grid grid-cols-1 gap-y-1 sm:grid-cols-[max-content_1fr] sm:gap-x-6 sm:gap-y-2 [&>dd]:min-w-0 [&>dd]:break-words max-sm:[&>dd]:mb-2";

function DetailsCard({
  destination,
  options,
  admin,
}: {
  destination: Destination;
  options: DestinationOptions;
  admin: boolean;
}) {
  const envPath = useEnvironmentPath();
  const change = useChangeDestination(destination.name);
  const pace = options.paces.find((p) => p.intervalSeconds === destination.intervalSeconds);
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Details</h2>
        </CardTitle>
        <CardDescription>
          {destination.sourceKind === "custom"
            ? "Each warehouse table has a row for each key of its topic, with the columns of the topic's latest value schema, and Changeport's own, which start with _CHANGEPORT_. A key whose last message is a tombstone stays, with _CHANGEPORT_DELETED set to TRUE."
            : "Each warehouse table has the source table's columns, and Changeport's own, which start with _CHANGEPORT_. A deleted row stays, with _CHANGEPORT_DELETED set to TRUE."}
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4 text-sm">
        <dl className={detailsGrid}>
          <dt className="text-muted-foreground">Source</dt>
          <dd>
            <Link
              to={envPath(`/sources/${destination.source}`)}
              className="font-medium underline-offset-4 hover:underline"
            >
              {destination.source}
            </Link>
          </dd>
          <dt className="text-muted-foreground">Account</dt>
          <dd>
            <code>{destination.account}</code>
          </dd>
          <dt className="text-muted-foreground">Tables land in</dt>
          <dd>
            <code className="break-all">
              {destination.database}.{destination.schema}
            </code>
          </dd>
          <dt className="text-muted-foreground">Warehouse</dt>
          <dd>
            <code className="break-all">{destination.warehouse}</code>
          </dd>
          <dt className="text-muted-foreground">User and role</dt>
          <dd>
            <code className="break-all">{destination.user}</code>
          </dd>
          <dt id="destination-pace-label" className="text-muted-foreground">
            Tables catch up
          </dt>
          <dd>
            {admin ? (
              <div className="flex flex-col gap-2">
                <Select
                  value={String(destination.intervalSeconds)}
                  disabled={change.isPending}
                  onValueChange={(value) => {
                    change.mutate({ intervalSeconds: Number(value) });
                  }}
                >
                  <SelectTrigger
                    aria-labelledby="destination-pace-label"
                    size="sm"
                    className="w-48"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {options.paces.map((p) => (
                      <SelectItem key={p.intervalSeconds} value={String(p.intervalSeconds)}>
                        {p.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                {pace && (
                  <span className="text-muted-foreground">
                    {formatCredits(pace.creditsPerMonth)} on an extra-small warehouse of its own
                  </span>
                )}
                {change.error && (
                  <span role="alert" className="text-destructive">
                    {errorText(change.error)}
                  </span>
                )}
              </div>
            ) : (
              (pace?.label ?? `Every ${String(destination.intervalSeconds)} seconds`)
            )}
          </dd>
          <dt className="text-muted-foreground">Added</dt>
          <dd>{formatAgo(destination.createdAt)}</dd>
        </dl>
        <EgressAddresses
          addresses={options.egressAddresses}
          title="Changeport signs in from"
          hint="The destination's network policy lets its user sign in from these addresses, and no others."
        />
        {admin && destination.setup && !settingUp(destination) && (
          <p className="text-muted-foreground">
            Should the checks find something changed in the account, the{" "}
            <Link
              to={envPath(`/destinations/${destination.name}/setup?step=sql`)}
              className="font-medium text-foreground underline underline-offset-4"
            >
              setup SQL
            </Link>{" "}
            puts it right, and running it again is safe.
          </p>
        )}
      </CardContent>
    </Card>
  );
}

function ManageCard({
  destination,
  remove,
}: {
  destination: Destination;
  remove: ReturnType<typeof useDeleteDestination>;
}) {
  const change = useChangeDestination(destination.name);
  const paused = destination.state === "Stopped";
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Manage</h2>
        </CardTitle>
        <CardDescription>
          A paused destination stops resuming your warehouse, and catches up when it resumes.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-3 text-sm">
        <div className="flex flex-wrap gap-2">
          <Button
            variant="outline"
            disabled={change.isPending}
            onClick={() => {
              change.mutate({ state: paused ? "Running" : "Stopped" });
            }}
          >
            {change.isPending ? (paused ? "Resuming" : "Pausing") : paused ? "Resume" : "Pause"}
          </Button>
          <DeleteDestinationDialog destination={destination} remove={remove} />
        </div>
        {change.error && (
          <p role="alert" className="text-destructive">
            {errorText(change.error)}
          </p>
        )}
      </CardContent>
    </Card>
  );
}

/** A destination just deleted: the SQL that removes what it left in the account. */
function Deleted({
  name,
  cleanup,
  crumbs,
}: {
  name: string;
  cleanup: DestinationSQL;
  crumbs: { label: string; to: string }[];
}) {
  const envPath = useEnvironmentPath();
  return (
    <Page crumbs={crumbs} title={`Deleted ${name}`}>
      <Card>
        <CardHeader>
          <CardTitle>
            <h2>Remove what it left in your account</h2>
          </CardTitle>
          <CardDescription>
            Its user, network policy and role, and the table that kept its place, remain in your
            Snowflake account until you drop them. Copy the SQL now: the console cannot show it
            again.
          </CardDescription>
        </CardHeader>
        <CardContent className="flex flex-col gap-5">
          <SqlBlock sql={cleanup} label="SQL" />
          <Button asChild className="self-start">
            <Link to={envPath("/destinations")}>Back to destinations</Link>
          </Button>
        </CardContent>
      </Card>
    </Page>
  );
}
