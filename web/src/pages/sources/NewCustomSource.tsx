import { useState, type ReactNode } from "react";
import { Link, useNavigate } from "react-router";
import {
  ApiError,
  errorText,
  type NewCustomSource,
  type SourceOptions,
  type Topic,
} from "@/api/client";
import { useCreateSource, useSourceOptions, useTopics } from "@/api/queries";
import { Notice } from "@/components/Notice";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Field } from "@/components/Wizard";
import { sourceNameProblem } from "@/lib/sourceName";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { CreateTopicDialog } from "@/pages/overview/CreateTopicDialog";
import { TopicPicker, type CreatedTopic } from "@/pages/sources/TopicPicker";

/** The choice of a new source's kind, for admins: a Postgres database, or a program of their own. */
export function NewSourceKind() {
  return (
    <CustomerArea>
      {(_, admin) =>
        admin ? (
          <KindChoice />
        ) : (
          <Notice title="Admins only">Ask an admin of your organization to add a source.</Notice>
        )
      }
    </CustomerArea>
  );
}

const kinds = [
  {
    path: "/sources/new/postgres",
    title: "A Postgres database",
    description:
      "Streams the database's tables into topics: their existing rows first, then every insert, update and delete.",
  },
  {
    path: "/sources/new/custom",
    title: "Your own program",
    description:
      "Gives a program of yours a Kafka user that writes only its topics, with Avro schemas held to rules, so that its topics can land in your warehouse.",
  },
];

function KindChoice() {
  const envPath = useEnvironmentPath();
  const crumbs = [...useEnvironmentCrumb(), { label: "Sources", to: envPath("/sources") }];
  return (
    <Page crumbs={crumbs} title="Add a source" className="[&>*]:max-w-3xl">
      <Card>
        <CardHeader>
          <CardTitle>
            <h2>What writes the topics?</h2>
          </CardTitle>
        </CardHeader>
        <CardContent>
          <SourceKinds path={envPath} />
        </CardContent>
      </Card>
    </Page>
  );
}

/** The kinds of source to add, each a link to its form, at path's page. */
export function SourceKinds({ path }: { path: (page: string) => string }) {
  return (
    <ul className="flex flex-col gap-3">
      {kinds.map((kind) => (
        <li key={kind.path}>
          <Link
            to={path(kind.path)}
            className="flex flex-col gap-1 rounded-lg border p-4 text-sm transition-colors hover:bg-muted/50 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
          >
            <span className="font-medium">{kind.title}</span>
            <span className="text-muted-foreground">{kind.description}</span>
          </Link>
        </li>
      ))}
    </ul>
  );
}

/** The form that adds a custom source, for admins. */
export function NewCustomSource() {
  return (
    <CustomerArea>
      {(_, admin) =>
        admin ? (
          <Options />
        ) : (
          <Notice title="Admins only">
            Ask an admin of your organization to add a custom source.
          </Notice>
        )
      }
    </CustomerArea>
  );
}

function Options() {
  const options = useSourceOptions();
  if (options.isPending) {
    return <Notice title="Loading" busy />;
  }
  if (options.isError) {
    return <Notice title="The console is unavailable">{errorText(options.error)}</Notice>;
  }
  return <CustomSourceForm options={options.data} />;
}

function CustomSourceForm({ options }: { options: SourceOptions }) {
  const envPath = useEnvironmentPath();
  const navigate = useNavigate();
  const crumbs = [
    ...useEnvironmentCrumb(),
    { label: "Sources", to: envPath("/sources") },
    { label: "Add a source", to: envPath("/sources/new") },
  ];
  const topics = useTopics();
  const create = useCreateSource();
  return (
    <Page
      crumbs={crumbs}
      title="Add a custom source"
      description="Your program writes its topics as the source's own user, and registers their schemas with its credentials."
      className="[&>*]:max-w-3xl"
    >
      {topics.isPending && <Notice title="Loading the topics" busy />}
      {topics.isError && <p className="text-sm text-destructive">{errorText(topics.error)}</p>}
      {topics.data && (
        <CustomSourceFields
          options={options}
          topics={topics.data}
          pending={create.isPending}
          error={create.error}
          cancel={envPath("/sources")}
          createTopic={(onCreated) => (
            <CreateTopicDialog
              existing={topics.data.map((topic) => topic.name)}
              variant="outline"
              onCreated={onCreated}
            />
          )}
          onSubmit={(source) => {
            create.mutate(source, {
              onSuccess: (created) => {
                void navigate(envPath(`/sources/${created.name}`));
              },
            });
          }}
        />
      )}
    </Page>
  );
}

/**
 * The fields of a new custom source, its name and its topics, and its
 * button: the API's problem shows by the field it is about.
 */
export function CustomSourceFields({
  options,
  topics,
  pending,
  error,
  cancel,
  createTopic,
  onSubmit,
}: {
  options: SourceOptions;
  topics: Topic[];
  pending: boolean;
  error: Error | null;
  cancel: string;
  createTopic?: ((onCreated: (topic: CreatedTopic) => void) => ReactNode) | undefined;
  onSubmit: (source: NewCustomSource) => void;
}) {
  const [name, setName] = useState("");
  const [selected, setSelected] = useState<string[]>([]);
  const nameProblem = sourceNameProblem(name, options.maxNameLength);
  const problem = error instanceof ApiError ? error.problem : undefined;
  const fieldProblem = (field: string) =>
    problem?.field === field ? (problem.detail ?? problem.title) : null;
  const generalProblem = error && !problem?.field ? errorText(error) : null;
  const ready = name !== "" && nameProblem === null && selected.length > 0;
  return (
    <form
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        if (ready) {
          onSubmit({ kind: "custom", name, topics: selected });
        }
      }}
    >
      <Card>
        <CardContent className="flex flex-col gap-6">
          <Field
            id="source-name"
            label="Source name"
            hint={`Its Kafka user is source-${name || "shop-app"}.`}
            problem={nameProblem ?? fieldProblem("name")}
          >
            <Input
              id="source-name"
              autoComplete="off"
              value={name}
              onChange={(event) => {
                setName(event.target.value);
              }}
            />
          </Field>
          <fieldset className="flex flex-col gap-2">
            <legend className="mb-1 text-sm font-medium">Topics it writes</legend>
            <p className="text-sm text-muted-foreground">
              A topic that already holds messages may join; what it held before won&apos;t land in
              your destinations.
            </p>
            <TopicPicker
              topics={topics}
              selected={selected}
              onChange={setSelected}
              max={options.maxCustomTopics}
              createTopic={createTopic}
            />
            {fieldProblem("topics") && (
              <p role="alert" className="text-sm text-destructive">
                {fieldProblem("topics")}
              </p>
            )}
          </fieldset>
          {generalProblem && (
            <p role="alert" className="text-sm text-destructive">
              {generalProblem}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <Button asChild variant="outline">
              <Link to={cancel}>Cancel</Link>
            </Button>
            <Button type="submit" disabled={!ready || pending}>
              {pending ? "Adding" : "Add source"}
            </Button>
          </div>
        </CardContent>
      </Card>
    </form>
  );
}
