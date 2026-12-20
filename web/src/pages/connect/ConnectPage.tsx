import { ChevronDown } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router";
import type { Customer, Topic } from "@/api/client";
import { useConnection, useTopics } from "@/api/queries";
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
  exampleTopics,
  readingEnvironment,
  startersFirst,
} from "@/lib/examples";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { Examples } from "@/pages/connect/Examples";
import { ConnectionCard } from "@/pages/overview/ConnectionCard";

const reading = startersFirst(connectingExamples.reading);
const writing = startersFirst(connectingExamples.writing);

/** A card's header with its action under the text on phones, where beside it would squeeze it. */
const stackedHeader =
  "max-sm:flex max-sm:flex-col max-sm:items-start max-sm:*:data-[slot=card-action]:mt-2";

/** What the examples name until a topic is picked, or the cluster has one. */
const placeholderTopic = "my-topic";

/**
 * How the environment's apps that read connect to its cluster: the address
 * and credentials, client.properties for admins, and the connection guide's
 * examples (docs/console.md). Apps that write are sources, which the page
 * says first; those a custom source doesn't take find their examples last.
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
 * The connection guide's examples that read a topic, in every language it
 * has, for the first topic or another the viewer picks. Topics a source
 * writes are left out, as they hold Avro, which the examples don't decode.
 * Without topics, as when they can't be loaded, it says nothing of them.
 */
export function ReadingCard({
  path,
  topics,
  credentials,
  admin,
}: {
  path: EnvironmentPath;
  topics: Topic[] | undefined;
  credentials: Credentials;
  admin: boolean;
}) {
  const readable = exampleTopics(topics ?? []);
  const [picked, setPicked] = useState<string>();
  const topic = (readable.find((t) => t.name === picked) ?? readable[0])?.name;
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
          <DocsLink page="connecting.html" className="text-foreground underline">
            Read the connection guide
          </DocsLink>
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
            topics={readable}
            topic={topic}
            onPick={setPicked}
            note="Your other consumers of the topic still get every message."
          />
        )}
        {topics && readable.length < topics.length && (
          <SourceTopicsNote topics={topics} all={readable.length === 0} />
        )}
        <Examples
          programs={[{ examples: reading }]}
          environment={readingEnvironment({ ...credentials, topic: topic ?? placeholderTopic })}
        />
      </CardContent>
    </Card>
  );
}

/** Why the examples leave out the topics sources write, and where the docs say how to read those. */
function SourceTopicsNote({ topics, all }: { topics: Topic[]; all: boolean }) {
  const postgres = topics.some((topic) => topic.sources.some((s) => s.kind === "postgres"));
  return (
    <p className="text-muted-foreground">
      {all
        ? `Sources write all of this cluster's topics, so the examples read ${placeholderTopic}. Your topics`
        : "Topics your sources write aren't listed. They"}{" "}
      hold Avro, which takes an Avro deserializer and the schema registry.{" "}
      <DocsLink
        page={postgres ? "postgres.html#what-arrives-in-kafka" : "custom-sources.html#the-rules"}
        className="text-foreground underline"
      >
        {postgres ? "What arrives in Kafka" : "What custom sources write"}
      </DocsLink>
    </p>
  );
}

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
  const writable = exampleTopics(topics ?? []);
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
  note: string;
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
