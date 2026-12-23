import { useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router";
import {
  errorText,
  ApiError,
  type DestinationOptions,
  type Problem,
  type SourceKind,
  type TableRef,
} from "@/api/client";
import {
  useCreateDestination,
  useDestinationOptions,
  useDestinationTables,
  useSources,
} from "@/api/queries";
import { Notice } from "@/components/Notice";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { RadioGroup } from "@/components/ui/radio-group";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Choice, Field, StepCard, WizardSteps } from "@/components/Wizard";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { DestinationTablePicker } from "@/pages/destinations/DestinationTablePicker";
import { formatCredits, wizardSteps } from "@/pages/destinations/wizard";

const destinationName = /^[a-z]([a-z0-9-]*[a-z0-9])?$/;

/** A database, schema or warehouse name Snowflake takes without quotes. */
const objectName = /^[A-Za-z_][A-Za-z0-9_$]*$/;

/** The fields of each of the wizard's steps here, where their problems show. */
const stepFields: string[][] = [
  ["name", "source", "account", "database", "schema", "warehouse"],
  ["tables", "topics", "intervalSeconds"],
];

/** A source a destination may deliver, of either kind. */
interface SourceChoice {
  name: string;
  kind: SourceKind;
}

/**
 * The first steps of adding a Snowflake destination, for admins: where it
 * lands and what it delivers. Creating it gives it its key, and the setup
 * page takes over.
 */
export function NewDestination() {
  return (
    <CustomerArea>
      {(_, admin) =>
        admin ? (
          <Options />
        ) : (
          <Notice title="Admins only">
            Ask an admin of your organization to add a Snowflake destination.
          </Notice>
        )
      }
    </CustomerArea>
  );
}

function Options() {
  const options = useDestinationOptions();
  const sources = useSources();
  // A source's page links here with it chosen.
  const [params] = useSearchParams();
  if (options.isPending || sources.isPending) {
    return <Notice title="Loading" busy />;
  }
  if (options.isError || sources.isError) {
    return (
      <Notice title="The console is unavailable">
        {(options.error ?? sources.error)?.message}
      </Notice>
    );
  }
  const choices = sources.data
    .filter((s) => !s.deleting)
    .map((s): SourceChoice => ({ name: s.name, kind: s.kind }));
  const asked = params.get("source");
  const initial =
    choices.find((s) => s.name === asked)?.name ?? (choices.length === 1 ? choices[0]?.name : "");
  return <Wizard options={options.data} sources={choices} initialSource={initial ?? ""} />;
}

interface Draft {
  name: string;
  source: string;
  account: string;
  database: string;
  schema: string;
  warehouse: string;
  tables: TableRef[];
  intervalSeconds: number;
}

function Wizard({
  options,
  sources,
  initialSource,
}: {
  options: DestinationOptions;
  sources: SourceChoice[];
  initialSource: string;
}) {
  const envPath = useEnvironmentPath();
  const crumbs = useEnvironmentCrumb();
  const navigate = useNavigate();
  const [step, setStep] = useState(0);
  const [draft, setDraft] = useState<Draft>({
    name: "",
    source: initialSource,
    account: "",
    database: "",
    schema: "",
    warehouse: "",
    tables: [],
    intervalSeconds: options.defaultIntervalSeconds,
  });
  const [problem, setProblem] = useState<Problem | null>(null);
  const tables = useDestinationTables(step === 1 ? draft.source : "");
  const create = useCreateDestination();
  const custom = sources.find((s) => s.name === draft.source)?.kind === "custom";
  const noun = custom ? "topic" : "table";

  const place = `${draft.database.trim().toUpperCase()}.${draft.schema.trim().toUpperCase()}`;
  const fieldProblem = (field: string) =>
    problem?.field === field ? (problem.detail ?? problem.title) : null;
  const objectProblem = (value: string) =>
    value === "" || objectName.test(value.trim())
      ? null
      : "Use letters, digits, underscores and dollar signs, starting with a letter or underscore.";
  const problems = {
    name:
      draft.name === ""
        ? null
        : draft.name.length > options.maxNameLength
          ? `Use at most ${String(options.maxNameLength)} characters.`
          : destinationName.test(draft.name)
            ? null
            : "Use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit.",
    database: objectProblem(draft.database),
    schema: objectProblem(draft.schema),
    warehouse: objectProblem(draft.warehouse),
  };
  const canContinue = [
    draft.name !== "" &&
      draft.source !== "" &&
      draft.account.trim() !== "" &&
      draft.database.trim() !== "" &&
      draft.schema.trim() !== "" &&
      draft.warehouse.trim() !== "" &&
      Object.values(problems).every((p) => p === null),
    draft.tables.length > 0,
  ][step];
  // A problem with a field of another step sends the wizard back to it.
  const generalProblem =
    problem && !(problem.field && stepFields[step]?.includes(problem.field))
      ? (problem.detail ?? problem.title)
      : null;

  const next = async () => {
    setProblem(null);
    if (step === 0) {
      setStep(1);
      return;
    }
    try {
      const destination = await create.mutateAsync({
        name: draft.name,
        source: draft.source,
        account: draft.account.trim(),
        database: draft.database.trim(),
        schema: draft.schema.trim(),
        warehouse: draft.warehouse.trim(),
        ...(custom ? { topics: draft.tables.map((t) => t.name) } : { tables: draft.tables }),
        intervalSeconds: draft.intervalSeconds,
      });
      void navigate(envPath(`/destinations/${destination.name}/setup`), { replace: true });
    } catch (error) {
      const p =
        error instanceof ApiError
          ? (error.problem ?? { title: error.message, status: error.status })
          : { title: error instanceof Error ? error.message : String(error), status: 0 };
      setProblem(p);
      if (p.field && stepFields[0]?.includes(p.field)) {
        setStep(0);
      }
    }
  };

  return (
    <Page
      crumbs={[...crumbs, { label: "Destinations", to: envPath("/destinations") }]}
      title="Add a Snowflake destination"
      className="[&>*]:max-w-3xl"
    >
      <WizardSteps steps={wizardSteps(custom ? "custom" : "postgres")} step={step} />
      <form
        onSubmit={(event) => {
          event.preventDefault();
          if (canContinue && !create.isPending) {
            void next();
          }
        }}
        noValidate
      >
        <Card>
          {step === 0 && (
            <StepCard
              title="Connect"
              description="Where the tables land in your Snowflake account. Changeport signs in as a service user of its own, which the next steps set up."
            >
              <Field
                id="destination-name"
                label="Destination name"
                hint="Your name for it in the console, such as analytics."
                problem={problems.name ?? fieldProblem("name")}
              >
                <Input
                  id="destination-name"
                  autoComplete="off"
                  value={draft.name}
                  onChange={(event) => {
                    setDraft({ ...draft, name: event.target.value });
                  }}
                />
              </Field>
              <Field
                id="destination-source"
                label="Source"
                hint={
                  sources.length === 0 ? (
                    <>
                      A destination delivers a Postgres source&apos;s tables, or a custom
                      source&apos;s topics.{" "}
                      <Link
                        to={envPath("/sources/new")}
                        className="font-medium text-foreground underline underline-offset-4"
                      >
                        Add a source
                      </Link>{" "}
                      first.
                    </>
                  ) : (
                    "The Postgres source whose tables it delivers, or the custom source whose topics it delivers."
                  )
                }
                problem={fieldProblem("source")}
              >
                <Select
                  value={draft.source}
                  disabled={sources.length === 0}
                  onValueChange={(value) => {
                    setDraft({ ...draft, source: value, tables: [] });
                  }}
                >
                  <SelectTrigger id="destination-source" className="w-full sm:w-72">
                    <SelectValue placeholder="Choose a source" />
                  </SelectTrigger>
                  <SelectContent>
                    {sources.map((source) => (
                      <SelectItem key={source.name} value={source.name}>
                        <span className="[overflow-wrap:anywhere]">{source.name}</span>{" "}
                        <span className="ml-1 text-muted-foreground">
                          {source.kind === "custom" ? "Custom source" : "Postgres"}
                        </span>
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </Field>
              <Field
                id="destination-account"
                label="Account identifier"
                hint="ORGANIZATION-ACCOUNT, as Snowsight shows it under your account's details, or the account's URL."
                problem={fieldProblem("account")}
              >
                <Input
                  id="destination-account"
                  autoComplete="off"
                  spellCheck={false}
                  placeholder="ACME-ANALYTICS"
                  value={draft.account}
                  onChange={(event) => {
                    setDraft({ ...draft, account: event.target.value });
                  }}
                />
              </Field>
              <div className="grid gap-5 sm:grid-cols-2">
                <Field
                  id="destination-database"
                  label="Database"
                  hint="An existing database."
                  problem={problems.database ?? fieldProblem("database")}
                >
                  <Input
                    id="destination-database"
                    autoComplete="off"
                    spellCheck={false}
                    placeholder="ANALYTICS"
                    value={draft.database}
                    onChange={(event) => {
                      setDraft({ ...draft, database: event.target.value });
                    }}
                  />
                </Field>
                <Field
                  id="destination-schema"
                  label="Schema"
                  hint="The setup SQL creates it if there is none."
                  problem={problems.schema ?? fieldProblem("schema")}
                >
                  <Input
                    id="destination-schema"
                    autoComplete="off"
                    spellCheck={false}
                    placeholder="SHOP"
                    value={draft.schema}
                    onChange={(event) => {
                      setDraft({ ...draft, schema: event.target.value });
                    }}
                  />
                </Field>
              </div>
              <Field
                id="destination-warehouse"
                label="Warehouse"
                hint="Runs the merges, billed to your account. A warehouse of its own, extra small, keeps their cost apart."
                problem={problems.warehouse ?? fieldProblem("warehouse")}
              >
                <Input
                  id="destination-warehouse"
                  autoComplete="off"
                  spellCheck={false}
                  placeholder="CHANGEPORT_WH"
                  value={draft.warehouse}
                  onChange={(event) => {
                    setDraft({ ...draft, warehouse: event.target.value });
                  }}
                />
              </Field>
            </StepCard>
          )}

          {step === 1 && (
            <StepCard
              title={custom ? "Choose topics" : "Choose tables"}
              description={
                custom
                  ? `Each topic lands in ${place} as a warehouse table of its own, a row for each key: the messages it holds from when it joined the source first, then each one written since, merged at the pace you choose. Messages written before it joined don't land.`
                  : `Each table lands in ${place} as a warehouse table of its own: its rows first, then its changes, merged at the pace you choose.`
              }
            >
              {tables.isPending && (
                <p className="text-sm text-muted-foreground" role="status">
                  Listing the source&apos;s {noun}s
                </p>
              )}
              {tables.isError && (
                <p role="alert" className="text-sm text-destructive">
                  {errorText(tables.error)}
                </p>
              )}
              {tables.data && (
                <DestinationTablePicker
                  tables={tables.data}
                  selected={draft.tables}
                  max={options.maxTables}
                  noun={noun}
                  onChange={(chosen) => {
                    setDraft({ ...draft, tables: chosen });
                  }}
                />
              )}
              {fieldProblem(`${noun}s`) && (
                <p className="text-sm text-destructive">{fieldProblem(`${noun}s`)}</p>
              )}
              <fieldset className="flex flex-col gap-2">
                <legend className="mb-1 text-sm font-medium">How often tables catch up</legend>
                <p className="mb-2 text-sm text-muted-foreground">
                  Snowflake bills at least a minute each time a catch-up resumes the warehouse. The
                  credits are about what an extra-small warehouse of its own, suspended a minute
                  after its last query, uses a month for a few tables.
                </p>
                <RadioGroup
                  value={String(draft.intervalSeconds)}
                  onValueChange={(value) => {
                    setDraft({ ...draft, intervalSeconds: Number(value) });
                  }}
                  className="grid gap-3 sm:grid-cols-2"
                >
                  {options.paces.map((pace) => (
                    <Choice
                      key={pace.intervalSeconds}
                      name="pace"
                      value={String(pace.intervalSeconds)}
                      title={pace.label}
                    >
                      {formatCredits(pace.creditsPerMonth)}
                    </Choice>
                  ))}
                </RadioGroup>
                {fieldProblem("intervalSeconds") && (
                  <p className="text-sm text-destructive">{fieldProblem("intervalSeconds")}</p>
                )}
              </fieldset>
            </StepCard>
          )}

          {generalProblem && (
            <CardContent className="pt-0">
              <p role="alert" className="text-sm text-destructive">
                {generalProblem}
              </p>
            </CardContent>
          )}

          <CardContent className="flex flex-wrap items-center justify-between gap-3 border-t pt-4">
            {step === 0 ? (
              <Button type="button" variant="outline" asChild>
                <Link to={envPath("/destinations")}>Cancel</Link>
              </Button>
            ) : (
              <Button
                type="button"
                variant="outline"
                disabled={create.isPending}
                onClick={() => {
                  setProblem(null);
                  setStep(0);
                }}
              >
                Back
              </Button>
            )}
            <Button type="submit" disabled={!canContinue || create.isPending}>
              {step === 0 ? "Continue" : create.isPending ? "Creating" : "Create destination"}
            </Button>
          </CardContent>
        </Card>
      </form>
    </Page>
  );
}
