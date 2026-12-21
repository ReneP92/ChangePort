import { ChevronDown } from "lucide-react";
import { type ReactNode, useState } from "react";
import { Link } from "react-router";
import type { Customer, Topic } from "@/api/client";
import { useConnection, useSourceOptions, useTopics } from "@/api/queries";
import { DocsLink } from "@/components/DocsLink";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import connectingExamples from "@/lib/connecting-examples.json";
import {
  exampleEnvironment,
  readingEnvironment,
  startersFirst,
  writableTopics,
} from "@/lib/examples";
import readingSourcesExamples from "@/lib/reading-sources-examples.json";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { Examples } from "@/pages/connect/Examples";
import { ConnectionCard } from "@/pages/overview/ConnectionCard";

const reading = startersFirst(connectingExamples.reading);
const writing = startersFirst(connectingExamples.writing);
const readingSources = startersFirst(readingSourcesExamples);

/** A card's header with its action under the text on phones, where beside it would squeeze it. */
const stackedHeader =
  "max-sm:flex max-sm:flex-col max-sm:items-start max-sm:*:data-[slot=card-action]:mt-2";

/** What the examples name until a topic is picked, or the cluster has one. */
const placeholderTopic = "my-topic";

/**
 * How the environment's apps that read connect to its cluster: the address
 * and credentials, client.properties for admins, and the docs' examples for
 * any topic, which for a source's decode its Avro (docs/console.md). Apps
 * that write are sources, which the page says first; those a custom source
 * doesn't take find their examples last.
 */
export function ConnectPage() {
  return (
    <CustomerArea>
      {(customer, admin) => <ConnectView customer={customer} admin={admin} />}
    </CustomerArea>
  );
}

function ConnectView({ customer, admin }: { customer: Customer; admin: boolean }) {
  const crumbs = useEnvironmentCrumb();
  const envPath = useEnvironmentPath();
  const connection = useConnection();
  const topics = useTopics();
  const options = useSourceOptions();
  const credentials = {
    bootstrap: connection.data?.bootstrapAddress ?? customer.bootstrapAddress ?? "",
    username: connection.data?.username ?? "admin",
  };
  return (
    <Page
      crumbs={crumbs}
      title="Connect"
      description="How your apps that read topics connect to this cluster."
    >
      <WritersCard path={envPath} admin={admin} />
      <ConnectionCard admin={admin} />
      {topics.isPending && <p className="text-sm text-muted-foreground">Loading the topics</p>}
      {topics.isError && <p className="text-sm text-destructive">{topics.error.message}</p>}
      {!topics.isPending && (
        <>
          <ReadingCard
            path={envPath}
            topics={topics.data}
            registryURL={options.isPending ? undefined : (options.data?.registryURL ?? null)}
            credentials={credentials}
            admin={admin}
          />
          <WritingCard topics={topics.data} credentials={credentials} />
        </>
      )}
    </Page>
  );
}

/** The address of a page of the environment's. */
type EnvironmentPath = (page: string) => string;

/** Sends apps that write to Sources, before they take the cluster's general credentials. */
export function WritersCard({ path, admin }: { path: EnvironmentPath; admin: boolean }) {
  return (
    <Card>
      <CardHeader className={stackedHeader}>
        <CardTitle>
          <h2>Does your app write to topics?</h2>
        </CardTitle>
        <CardDescription>
          Then it&apos;s a source, with a Kafka user of its own that writes only its topics.
          {!admin && " Ask an admin of your organization to add one."}
        </CardDescription>
        <CardAction>
          <Button asChild variant="outline" size="sm">
            {admin ? (
              <Link to={path("/sources/new/custom")}>Add a custom source</Link>
            ) : (
              <Link to={path("/sources")}>See the sources</Link>
            )}
          </Button>
        </CardAction>
      </CardHeader>
    </Card>
  );
}

interface Credentials {
  bootstrap: string;
  username: string;
}

/**
 * The examples that read a topic, in every language they have, for the first
 * topic that no source writes or another the viewer picks. A source's topic
 * holds Avro, which its examples decode with the schemas of the registry,
 * at registryURL: undefined while it loads, null without one. Without
 * topics, as when they can't be loaded, it says nothing of them.
 */
export function ReadingCard({
  path,
  topics,
  registryURL,
  credentials,
  admin,
}: {
  path: EnvironmentPath;
  topics: Topic[] | undefined;
  registryURL: string | null | undefined;
  credentials: Credentials;
  admin: boolean;
}) {
  const [picked, setPicked] = useState<string>();
  const all = topics ?? [];
  const topic = all.find((t) => t.name === picked) ?? writableTopics(all)[0] ?? all[0];
  const avro = topic !== undefined && topic.sources.length > 0;
  const connection = { ...credentials, topic: topic?.name ?? placeholderTopic };
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Read a topic</h2>
        </CardTitle>
        <CardDescription>
          Set these variables in your app&apos;s folder, next to client.properties
          {admin ? "" : ", which an admin of your organization can give you"}, and pick your
          language. Each example reads the topic as a consumer group, from its oldest message, until
          you stop it.{" "}
          {avro ? (
            <DocsLink page="reading-sources.html" className="text-foreground underline">
              Read about your sources&apos; topics
            </DocsLink>
          ) : (
            <DocsLink page="connecting.html" className="text-foreground underline">
              Read the connection guide
            </DocsLink>
          )}
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-4 text-sm">
        {topics?.length === 0 && (
          <p className="text-muted-foreground">
            The examples read {placeholderTopic} until this cluster has a topic.{" "}
            {admin ? (
              <>
                <Link to={path("/")} className="text-foreground underline underline-offset-4">
                  Create one on the overview
                </Link>
                .
              </>
            ) : (
              "Ask an admin of your organization to create one."
            )}
          </p>
        )}
        {topic !== undefined && (
          <ExampleTopic
            id="reading-topic"
            topics={all}
            topic={topic.name}
            onPick={setPicked}
            note={
              avro ? (
                <>
                  {writtenBy(topic)}, in Avro: the examples decode each message with the schema it
                  was written with, from your schema registry. Your other consumers of the topic
                  still get every message.{" "}
                  <DocsLink
                    page="reading-sources.html#what-a-message-holds"
                    className="text-foreground underline"
                  >
                    What a message holds
                  </DocsLink>
                </>
              ) : (
                "Your other consumers of the topic still get every message."
              )
            }
          />
        )}
        {!avro && (
          <Examples
            key="text"
            programs={[{ examples: reading }]}
            environment={readingEnvironment(connection)}
          />
        )}
        {avro && registryURL === null && (
          <p className="text-muted-foreground">
            The examples show here once your schema registry is ready.
          </p>
        )}
        {avro && registryURL && (
          <Examples
            key="avro"
            programs={[{ examples: readingSources }]}
            environment={readingEnvironment(connection, registryURL)}
          />
        )}
      </CardContent>
    </Card>
  );
}

/** Which sources write a topic, such as "Postgres source shop writes it". */
function writtenBy(topic: Topic): string {
  const [only, ...more] = topic.sources;
  if (only !== undefined && more.length === 0) {
    return `${only.kind === "postgres" ? "Postgres" : "Custom"} source ${only.name} writes it`;
  }
  return `Sources ${names.format(topic.sources.map((source) => source.name))} write it`;
}

/** Lists names as the console's copy does, without a comma before "and". */
const names = new Intl.ListFormat("en-GB", { type: "conjunction" });

/**
 * The guide's examples that write to a topic, for the apps a custom source
 * doesn't take, folded away as they are few. No topic is picked for the
 * viewer, as each example writes a message that the topic's consumers read.
 */
export function WritingCard({
  topics,
  credentials,
}: {
  topics: Topic[] | undefined;
  credentials: Credentials;
}) {
  const writable = writableTopics(topics ?? []);
  const [picked, setPicked] = useState<string>();
  const [open, setOpen] = useState(false);
  const topic = writable.find((t) => t.name === picked)?.name;
  return (
    <Collapsible open={open} onOpenChange={setOpen}>
      <Card>
        <CardHeader className={stackedHeader}>
          <CardTitle>
            <h2>Write without a source</h2>
          </CardTitle>
          <CardDescription>
            For what a custom source doesn&apos;t take: formats other than Avro, such as JSON or
            plain text, and compacted topics. The credentials above write to any topic that no
            source writes.
          </CardDescription>
          <CardAction>
            <CollapsibleTrigger asChild>
              <Button variant="ghost" size="sm" className="group">
                {open ? "Hide" : "Show"} examples
                <ChevronDown
                  aria-hidden
                  className="transition-transform group-data-[state=open]:rotate-180 motion-reduce:transition-none"
                />
              </Button>
            </CollapsibleTrigger>
          </CardAction>
        </CardHeader>
        {open && (
          <CardContent className="text-sm">
            <CollapsibleContent className="flex flex-col gap-4">
              {topics && writable.length === 0 && (
                <p className="text-muted-foreground">
                  The examples write to {placeholderTopic} until this cluster has a topic that no
                  source writes.
                </p>
              )}
              {writable.length > 0 && (
                <ExampleTopic
                  id="writing-topic"
                  topics={writable}
                  topic={topic}
                  onPick={setPicked}
                  note="Each example writes one message, which the topic's consumers read too, so a topic for trying the examples out is safest."
                />
              )}
              <Examples
                programs={[{ examples: writing }]}
                environment={exampleEnvironment({
                  ...credentials,
                  topic: topic ?? placeholderTopic,
                })}
              />
            </CollapsibleContent>
          </CardContent>
        )}
      </Card>
    </Collapsible>
  );
}

/** Picks the topic a card's examples name, with what running them does to it. */
function ExampleTopic({
  id,
  topics,
  topic,
  onPick,
  note,
}: {
  id: string;
  topics: Topic[];
  topic: string | undefined;
  onPick: (topic: string) => void;
  note: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-2">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <Label htmlFor={id}>Topic</Label>
        <Select value={topic ?? ""} onValueChange={onPick}>
          <SelectTrigger id={id} className="w-64 max-w-full">
            <SelectValue placeholder="Pick a topic" />
          </SelectTrigger>
          <SelectContent>
            {topics.map((t) => (
              <SelectItem key={t.name} value={t.name}>
                {t.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      <p className="text-muted-foreground">{note}</p>
    </div>
  );
}
