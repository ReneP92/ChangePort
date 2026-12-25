import { useState } from "react";
import { Link } from "react-router";
import {
  errorText,
  type CustomSource,
  type CustomSourceActivityDetail,
  type SourceOptions,
} from "@/api/client";
import {
  useChangeSource,
  useConnection,
  useDestinations,
  useDownloadSourceClientProperties,
  useRotateSourcePassword,
  useSourceActivity,
  useSourceOptions,
  useTopics,
} from "@/api/queries";
import { DocsLink } from "@/components/DocsLink";
import { Page, type Crumb } from "@/components/Page";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import customSourceExamples from "@/lib/custom-source-examples.json";
import {
  activitySentence,
  destinationsOf,
  messageStop,
  sourceEnvironment,
} from "@/lib/customSources";
import { startersFirst } from "@/lib/examples";
import { breakable, nameBreaks } from "@/lib/breakable";
import { formatRate } from "@/lib/format";
import { formatPerSecond } from "@/lib/pipelines";
import { useNow } from "@/lib/useNow";
import { cn } from "@/lib/utils";
import { useEnvironmentPath } from "@/lib/useEnvironment";
import { Examples } from "@/pages/connect/Examples";
import { Address } from "@/pages/overview/ConnectionCard";
import { CreateTopicDialog } from "@/pages/overview/CreateTopicDialog";
import { wideDialog } from "@/pages/sources/AddTablesDialog";
import { DeleteSourceDialog } from "@/pages/sources/DeleteSourceDialog";
import { SchemaChanges } from "@/pages/sources/SchemaChanges";
import { SourceDestinationsCard } from "@/pages/sources/SourceDestinationsCard";
import { detailsGrid } from "@/pages/sources/layout";
import { TopicPicker } from "@/pages/sources/TopicPicker";

const examples = startersFirst(customSourceExamples);

/**
 * A custom source's status, as a badge: Starting until its user's password
 * is made, then whether its programs write, or what holds it up.
 */
export function CustomStatusBadge({ source }: { source: CustomSource }) {
  if (source.deleting) {
    return <Badge variant="destructive">Being deleted</Badge>;
  }
  switch (source.reason) {
    case "Ready":
      // Also while the controller has yet to see a change of its topics.
      switch (source.activity?.state) {
        case "writing":
          return <Badge>Writing</Badge>;
        case "idle":
          return <Badge variant="outline">Idle</Badge>;
        case "waiting":
          return <Badge variant="secondary">Waiting</Badge>;
        default:
          // The metrics store can't say whether it writes.
          return <Badge>Ready</Badge>;
      }
    case "TopicRefused":
      return <Badge variant="destructive">Topic refused</Badge>;
    case "Unreachable":
      return <Badge variant="outline">Retrying</Badge>;
    case "RotatingPassword":
      return <Badge variant="secondary">New password</Badge>;
    case "WaitingForRegistry":
      return <Badge variant="secondary">Almost ready</Badge>;
    default:
      return <Badge variant="secondary">Starting</Badge>;
  }
}

/**
 * A custom source's page (docs/custom-sources.md): what it does, how its
 * programs connect, its topics, producers to start from, and for admins its
 * changes. Members see it all but the credentials and the buttons.
 */
export function CustomSourceView({
  source,
  admin,
  crumbs,
}: {
  source: CustomSource;
  admin: boolean;
  crumbs: Crumb[];
}) {
  const options = useSourceOptions();
  const connection = useConnection();
  const deleting = source.deleting ?? false;
  const activity = useSourceActivity(source.name, !deleting);
  const destinations = useDestinations();
  const stopped = destinationsOf(destinations.data, source).flatMap((d) =>
    d.tables.filter((t) => messageStop(t)),
  ).length;
  return (
    <Page
      crumbs={crumbs}
      title={<span className="break-all">{source.name}</span>}
      badge={<CustomStatusBadge source={source} />}
      description={`Custom source: your program writes ${countTopics(source.topics.length)} as its own Kafka user.`}
    >
      <CustomStatusNote source={source} detail={activity.data} stopped={stopped} />
      {deleting && (
        <Card>
          <CardHeader>
            <CardTitle>
              <h2>Being deleted</h2>
            </CardTitle>
            <CardDescription>
              Its user is gone, so its programs can no longer write. Its topics and their schemas
              stay.
            </CardDescription>
          </CardHeader>
        </Card>
      )}
      {!deleting && <ConnectCard source={source} options={options.data} admin={admin} />}
      <TopicsCard
        source={source}
        detail={activity.data}
        detailError={activity.isError ? errorText(activity.error) : undefined}
        admin={admin}
      />
      <SourceDestinationsCard source={source} admin={admin} />
      {!deleting && (
        <ExamplesCard
          source={source}
          bootstrap={connection.data?.bootstrapAddress}
          registryURL={options.data?.registryURL}
          admin={admin}
        />
      )}
      {admin && !deleting && options.data && <ManageCard source={source} options={options.data} />}
    </Page>
  );
}

function countTopics(n: number) {
  return n === 1 ? "1 topic" : `${String(n)} topics`;
}

/** What the source does, or waits for, in words, and the errors its programs report. */
export function CustomStatusNote({
  source,
  detail,
  stopped = 0,
}: {
  source: CustomSource;
  detail: CustomSourceActivityDetail | undefined;
  /** How many of its topics' tables, or their resyncs' copies, wait at a message that breaks the rules. */
  stopped?: number;
}) {
  const now = useNow();
  const refused = source.reason === "TopicRefused" || source.reason === "Unreachable";
  const ready = source.ready && !source.deleting;
  const errors = ready ? (detail?.errorsPerSecond ?? 0) : 0;
  let text = source.message;
  if (ready) {
    text = source.activity
      ? activitySentence(source.activity, source.user, now)
      : `Its programs can write its topics as user ${source.user}, with the schemas their serializers register.`;
  }
  return (
    <div
      role="status"
      className={cn(
        "flex flex-col gap-1 rounded-lg border p-3 text-sm",
        refused ? "border-destructive/40 bg-destructive/5 text-destructive" : "bg-muted/40",
      )}
    >
      <p>{text}</p>
      {errors > 0 && (
        <p className="text-destructive">
          Its programs report failing to send {formatPerSecond(errors, "record")}.
        </p>
      )}
      {stopped > 0 && (
        <p className="text-destructive">
          {stopped === 1 ? "A table of its topics" : `${String(stopped)} tables of its topics`}{" "}
          {stopped === 1 ? "waits" : "wait"} in Snowflake at a message its programs wrote that
          breaks the rules.{" "}
          <a href="#destinations" className="font-medium underline underline-offset-4">
            See which
          </a>
          .
        </p>
      )}
    </div>
  );
}

/**
 * How the source's programs connect: the cluster's address, the source's own
 * user, the schema registry, and for admins its client.properties and a new
 * password.
 */
function ConnectCard({
  source,
  options,
  admin,
}: {
  source: CustomSource;
  options: SourceOptions | undefined;
  admin: boolean;
}) {
  const connection = useConnection();
  const download = useDownloadSourceClientProperties(source.name);
  const [downloadError, setDownloadError] = useState<string | null>(null);
  const credentialsReady = source.credentialsReady ?? false;
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Connect</h2>
        </CardTitle>
        <CardDescription>
          Your program connects with the source&apos;s own user, which writes only its topics, and
          registers its Avro schemas with the same credentials.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4 text-sm">
        <dl className={detailsGrid}>
          <dt className="text-muted-foreground">Bootstrap servers</dt>
          <dd>
            {connection.data?.bootstrapAddress ? (
              <Address address={connection.data.bootstrapAddress} />
            ) : (
              <span className="text-muted-foreground">Known once the cluster is ready</span>
            )}
          </dd>
          <dt className="text-muted-foreground">Username</dt>
          <dd>
            <code className="break-all">{source.user}</code>
          </dd>
          <dt className="text-muted-foreground">Schema registry</dt>
          <dd>
            {options?.registryURL ? (
              <code>{breakable(options.registryURL, nameBreaks)}</code>
            ) : (
              <span className="text-muted-foreground">Known once the cluster is ready</span>
            )}
          </dd>
        </dl>
        {admin ? (
          <div className="flex flex-col gap-2">
            <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
              <Button
                disabled={!credentialsReady}
                onClick={() => {
                  setDownloadError(null);
                  download().catch((error: unknown) => {
                    setDownloadError(error instanceof Error ? errorText(error) : String(error));
                  });
                }}
              >
                Download client.properties
              </Button>
              <RotatePasswordDialog source={source} />
            </div>
            <span className="text-muted-foreground" role="status">
              {credentialsReady
                ? "It holds the source's password; keep it secret."
                : "Its password is being made. It's ready to download in a minute."}
            </span>
          </div>
        ) : (
          <p className="text-muted-foreground">
            Ask an admin of your organization for the source&apos;s client.properties.
          </p>
        )}
        {downloadError && (
          <p className="text-destructive" role="alert">
            {downloadError}
          </p>
        )}
      </CardContent>
    </Card>
  );
}

/** A button that asks for a new password, once the admin confirms the old one stops at once. */
function RotatePasswordDialog({ source }: { source: CustomSource }) {
  const [open, setOpen] = useState(false);
  const rotate = useRotateSourcePassword(source.name);
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        rotate.reset();
      }}
    >
      <DialogTrigger asChild>
        <Button variant="outline">Rotate password</Button>
      </DialogTrigger>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Rotate the password of {source.name}?</DialogTitle>
          <DialogDescription>
            The old password stops working at once: programs using it lose their connections within
            a minute, until they use the new client.properties.
          </DialogDescription>
        </DialogHeader>
        {rotate.error && (
          <p role="alert" className="text-sm text-destructive">
            {errorText(rotate.error)}
          </p>
        )}
        <DialogFooter>
          <DialogClose asChild>
            <Button type="button" variant="outline">
              Cancel
            </Button>
          </DialogClose>
          <Button
            variant="destructive"
            disabled={rotate.isPending}
            onClick={() => {
              rotate.mutate(undefined, {
                onSuccess: () => {
                  setOpen(false);
                },
              });
            }}
          >
            {rotate.isPending ? "Rotating" : "Rotate password"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

/**
 * The topics the source writes, each with whether it joined, what it held before, what its
 * programs report writing to it, and the changes of its schema that can hurt its consumers.
 */
function TopicsCard({
  source,
  detail,
  detailError,
  admin,
}: {
  source: CustomSource;
  detail: CustomSourceActivityDetail | undefined;
  detailError: string | undefined;
  admin: boolean;
}) {
  const envPath = useEnvironmentPath();
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Topics</h2>
        </CardTitle>
        <CardDescription>
          A topic joins once it keeps every message and its schemas meet the rules: its values stay
          readable both ways between versions, and its key never changes.
        </CardDescription>
      </CardHeader>
      <CardContent className="text-sm">
        <ul aria-label="Topics" className="flex flex-col divide-y">
          {source.topics.map((topic) => (
            <li
              key={topic.name}
              className="grid gap-x-4 gap-y-2 py-2.5 first:pt-0 last:pb-0 sm:grid-cols-[minmax(0,1fr)_max-content]"
            >
              <div className="flex min-w-0 flex-col gap-1">
                <Link
                  to={envPath(`/topics/${encodeURIComponent(topic.name)}`)}
                  className="font-medium [overflow-wrap:anywhere] underline-offset-4 hover:underline"
                >
                  {topic.name}
                </Link>
                {topic.heldData && (
                  <span className="leading-snug text-muted-foreground">
                    It held messages when it joined: what came before won&apos;t land in your
                    destinations.
                  </span>
                )}
                <TopicActivity
                  activity={detail?.topics.find(
                    (reportedTopic) => reportedTopic.name === topic.name,
                  )}
                />
              </div>
              {topic.joined ? (
                <Badge variant="secondary">Joined</Badge>
              ) : (
                <Badge variant="outline">Not joined yet</Badge>
              )}
              {!source.deleting && (
                <SchemaChanges
                  source={source.name}
                  target={{ topic: topic.name }}
                  name={topic.name}
                  topic={topic.name}
                  changes={topic.schemaChanges}
                  admin={admin}
                />
              )}
            </li>
          ))}
        </ul>
        {!source.deleting && (
          <ActivityNote source={source} detail={detail} detailError={detailError} />
        )}
      </CardContent>
    </Card>
  );
}

/**
 * Where the topics' rates and clients come from, and why they are missing: a source that
 * writes, of whose programs none reports its metrics, has its status from the brokers alone.
 */
export function ActivityNote({
  source,
  detail,
  detailError,
}: {
  source: CustomSource;
  detail: CustomSourceActivityDetail | undefined;
  detailError: string | undefined;
}) {
  const reported = detail?.topics.some((topic) => topic.clients.length > 0) ?? false;
  return (
    <div className="mt-4 flex flex-col gap-2">
      <p className="text-muted-foreground">
        {source.activity?.state === "writing" && detail && !reported
          ? "None of its programs report their writes per topic, so its status comes from the brokers alone. Java clients from 3.7 report them; clients built on librdkafka, such as Python's and Node.js's, and Go's franz-go don't."
          : "Rates and clients per topic, over the last 5 minutes, come from programs that report them: Java clients from 3.7. Others show in the status alone."}
      </p>
      {detailError && (
        <p className="text-destructive" role="alert">
          {detailError}
        </p>
      )}
    </div>
  );
}

/** What a source's programs report writing to one of its topics, and which programs. */
export function TopicActivity({
  activity,
}: {
  activity: CustomSourceActivityDetail["topics"][number] | undefined;
}) {
  if (!activity || activity.clients.length === 0) {
    return null;
  }
  return (
    <div className="flex flex-col gap-1">
      <span className="text-muted-foreground tabular-nums">
        {formatRate(activity.bytesPerSecond)},{" "}
        {formatPerSecond(activity.recordsPerSecond, "record")}
        {activity.errorsPerSecond > 0 && (
          <span className="text-destructive">
            , {formatPerSecond(activity.errorsPerSecond, "error")}
          </span>
        )}
      </span>
      <ul aria-label={`Clients writing ${activity.name}`} className="flex flex-col gap-0.5">
        {activity.clients.map((client) => (
          <li key={client.clientId} className="flex flex-wrap gap-x-2">
            <span className="[overflow-wrap:anywhere]">{client.clientId || "(no client ID)"}</span>
            <span className="text-muted-foreground tabular-nums">
              {client.instances > 1 ? `${String(client.instances)} instances, ` : ""}
              {formatRate(client.bytesPerSecond)}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

/**
 * The custom sources doc's producers, for the source's user and the first of
 * its topics, or another the viewer picks. Running one registers its
 * schemas, and with them the topic's key for good, so the card says so
 * before the code.
 */
export function ExamplesCard({
  source,
  bootstrap,
  registryURL,
  admin,
}: {
  source: CustomSource;
  bootstrap: string | undefined;
  registryURL: string | undefined;
  admin: boolean;
}) {
  const topics = source.topics.map((topic) => topic.name);
  const [picked, setPicked] = useState<string>();
  const topic = topics.find((name) => name === picked) ?? topics[0];
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Examples</h2>
        </CardTitle>
        <CardDescription>
          Each example writes an order to the topic, then deletes it. Set these variables in your
          program&apos;s folder, next to client.properties
          {admin ? "" : ", which an admin of your organization can give you"}, and pick your
          language.{" "}
          <DocsLink page="custom-sources.html" className="text-foreground underline">
            Read the custom sources guide
          </DocsLink>
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4 text-sm">
        <p className="rounded-lg border bg-muted/40 p-3">
          Running an example gives the topic an order&apos;s key, and a topic&apos;s key can&apos;t
          change afterwards. Try it on a topic made for that, or put your own schemas in first.
        </p>
        {topics.length > 1 && (
          <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
            <Label htmlFor="example-topic">Topic</Label>
            <Select value={topic ?? ""} onValueChange={setPicked}>
              <SelectTrigger id="example-topic" className="w-64 max-w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {topics.map((name) => (
                  <SelectItem key={name} value={name}>
                    {name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        )}
        {topic && bootstrap && registryURL ? (
          <Examples
            programs={[{ examples }]}
            environment={sourceEnvironment({
              bootstrap,
              username: source.user,
              registryURL,
              topic,
            })}
          />
        ) : (
          <p className="text-muted-foreground">
            The examples show here once the cluster and its schema registry are ready.
          </p>
        )}
      </CardContent>
    </Card>
  );
}

function ManageCard({ source, options }: { source: CustomSource; options: SourceOptions }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Manage</h2>
        </CardTitle>
        <CardDescription>
          Deleting the source removes its user at once; its topics and their schemas stay.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-wrap gap-2 text-sm">
        <ChangeTopicsDialog source={source} max={options.maxCustomTopics} />
        <DeleteSourceDialog source={source} />
      </CardContent>
    </Card>
  );
}

/** A button that opens the dialog to change the topics a source writes. */
function ChangeTopicsDialog({ source, max }: { source: CustomSource; max: number }) {
  const [open, setOpen] = useState(false);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button variant="outline">Change topics</Button>
      </DialogTrigger>
      <DialogContent className={wideDialog}>
        {/* Mounted per opening, so that every opening starts from the source's topics. */}
        {open && (
          <ChangeTopics
            source={source}
            max={max}
            onChanged={() => {
              setOpen(false);
            }}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function ChangeTopics({
  source,
  max,
  onChanged,
}: {
  source: CustomSource;
  max: number;
  onChanged: () => void;
}) {
  const topics = useTopics();
  const change = useChangeSource(source.name);
  const [selected, setSelected] = useState(source.topics.map((topic) => topic.name));
  const unchanged =
    selected.length === source.topics.length &&
    source.topics.every((topic) => selected.includes(topic.name));
  return (
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        change.mutate({ topics: selected }, { onSuccess: onChanged });
      }}
    >
      <DialogHeader>
        <DialogTitle>Change the topics of {source.name}</DialogTitle>
        <DialogDescription>
          A topic the source leaves keeps its messages and schemas, and stays yours.
        </DialogDescription>
      </DialogHeader>
      {topics.isPending && <p className="text-sm text-muted-foreground">Loading the topics</p>}
      {topics.isError && <p className="text-sm text-destructive">{errorText(topics.error)}</p>}
      {topics.data && (
        <TopicPicker
          topics={topics.data}
          selected={selected}
          onChange={setSelected}
          max={max}
          source={source.name}
          createTopic={(onCreated) => (
            <CreateTopicDialog
              existing={topics.data.map((topic) => topic.name)}
              variant="outline"
              onCreated={onCreated}
            />
          )}
        />
      )}
      {change.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(change.error)}
        </p>
      )}
      <DialogFooter>
        <DialogClose asChild>
          <Button type="button" variant="outline">
            Cancel
          </Button>
        </DialogClose>
        <Button type="submit" disabled={selected.length === 0 || unchanged || change.isPending}>
          {change.isPending ? "Saving" : "Save topics"}
        </Button>
      </DialogFooter>
    </form>
  );
}
