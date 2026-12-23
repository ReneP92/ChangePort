import { LoaderCircle } from "lucide-react";
import { useState } from "react";
import { Link, useParams, useSearchParams } from "react-router";
import { errorText, ApiError, type Destination, type DestinationOptions } from "@/api/client";
import { useCheckDestination, useDestination, useDestinationOptions } from "@/api/queries";
import { Notice } from "@/components/Notice";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { StepCard, WizardSteps } from "@/components/Wizard";
import { tableName } from "@/lib/tables";
import { useEnvironmentCrumb, useEnvironmentPath } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { tableStates } from "@/pages/destinations/progress";
import {
  initialStep,
  setupStep,
  startStep,
  verifyStep,
  wizardSteps,
} from "@/pages/destinations/wizard";
import { CheckList } from "@/pages/sources/CheckList";
import { EgressAddresses } from "@/pages/sources/EgressAddresses";
import { SqlBlock } from "@/pages/sources/SqlBlock";

/**
 * The last steps of adding a Snowflake destination, for admins, once it
 * exists: the setup SQL to run, the checks, and its start. A destination
 * left half set up comes back here.
 */
export function DestinationSetup() {
  return (
    <CustomerArea>
      {(_, admin) =>
        admin ? (
          <Loader />
        ) : (
          <Notice title="Admins only">
            Ask an admin of your organization to set up the destination.
          </Notice>
        )
      }
    </CustomerArea>
  );
}

function Loader() {
  const envPath = useEnvironmentPath();
  const crumbs = [
    ...useEnvironmentCrumb(),
    { label: "Destinations", to: envPath("/destinations") },
  ];
  const { name = "" } = useParams();
  const destination = useDestination(name);
  const options = useDestinationOptions();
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
          {gone ? "It does not exist, or it has been deleted." : error?.message}
        </p>
      </Page>
    );
  }
  return <Setup destination={destination.data} options={options.data} />;
}

/** Whether the destination's account passed its latest checks. */
function passed(destination: Destination): boolean {
  return destination.checks?.ok === true && !destination.checking;
}

function Setup({
  destination,
  options,
}: {
  destination: Destination;
  options: DestinationOptions;
}) {
  const envPath = useEnvironmentPath();
  const crumbs = useEnvironmentCrumb();
  const page = envPath(`/destinations/${destination.name}`);
  const wantSQL = useSearchParams()[0].get("step") === "sql";
  const [step, setStep] = useState(() => initialStep(destination, wantSQL));
  const check = useCheckDestination(destination.name);
  const checking = check.isPending || destination.checking;
  const ok = passed(destination);

  const verify = () => {
    setStep(verifyStep);
    check.mutate();
  };

  return (
    <Page
      crumbs={[
        ...crumbs,
        { label: "Destinations", to: envPath("/destinations") },
        { label: destination.name, to: page },
      ]}
      title="Set up the destination"
      className="[&>*]:max-w-3xl"
    >
      <WizardSteps steps={wizardSteps(destination.sourceKind)} step={step} />
      <Card>
        {step === setupStep && (
          <StepCard
            title="Run the setup SQL"
            description={
              <>
                It lets Changeport in and no further: a role that may create tables in{" "}
                <code>
                  {destination.database}.{destination.schema}
                </code>{" "}
                and use <code>{destination.warehouse}</code>, a network policy that admits only
                Changeport&apos;s addresses, and the service user <code>{destination.user}</code>,
                which signs in with a key rather than a password.
              </>
            }
          >
            {destination.setup ? (
              <>
                <SqlBlock sql={destination.setup} label="SQL" />
                <p className="text-sm text-muted-foreground">
                  The SQL holds the public half of the user&apos;s key. The private half never
                  leaves Changeport. Running the SQL again changes nothing but the key and the
                  addresses.
                </p>
              </>
            ) : (
              <p className="flex items-center gap-2 text-sm text-muted-foreground" role="status">
                <LoaderCircle aria-hidden className="size-4 animate-spin motion-reduce:hidden" />
                {destination.setupMessage ?? "Preparing the destination's key"}
              </p>
            )}
            <EgressAddresses
              addresses={options.egressAddresses}
              title="Changeport signs in from"
              hint="The SQL's network policy lets Changeport's user sign in from these addresses, and no others."
            />
          </StepCard>
        )}

        {step === verifyStep && (
          <StepCard
            title="Verify"
            description="Changeport signs in as its user, as the destination will, and checks the role, the schema, the tables and the warehouse."
          >
            {checking ? (
              <p className="flex items-center gap-2 text-sm text-muted-foreground" role="status">
                <LoaderCircle aria-hidden className="size-4 animate-spin motion-reduce:hidden" />
                Checking the account. The warehouse check resumes it, which can take a minute.
              </p>
            ) : destination.checks ? (
              <>
                <CheckList report={destination.checks} label="Checks" />
                {!ok && (
                  <p className="text-sm text-muted-foreground">
                    Fix what failed, then check again. Changeport also checks again by itself.
                  </p>
                )}
              </>
            ) : null}
            {check.error && (
              <p role="alert" className="text-sm text-destructive">
                {errorText(check.error)}
              </p>
            )}
          </StepCard>
        )}

        {step === startStep && (
          <StepCard
            title="Start"
            description={
              destination.sourceKind === "custom"
                ? "Every check passed, so the destination has started. Each topic's messages from when it joined the source land first, then each one written since merges at the destination's pace."
                : "Every check passed, so the destination has started. Each table's existing rows land first, then its changes merge at the destination's pace."
            }
          >
            <ul
              aria-label={destination.sourceKind === "custom" ? "Topics" : "Tables"}
              className="flex flex-col divide-y rounded-lg border text-sm"
            >
              {destination.tables.map((table) => {
                const state = tableStates[table.state];
                return (
                  <li
                    key={tableName(table)}
                    className="flex flex-col gap-0.5 px-3 py-2.5 sm:flex-row sm:items-baseline sm:justify-between sm:gap-4"
                  >
                    <span className="font-medium [overflow-wrap:anywhere]">
                      {tableName(table)}
                      {table.warehouseTable && (
                        <span className="font-normal text-muted-foreground">
                          {" "}
                          → <code>{table.warehouseTable}</code>
                        </span>
                      )}
                    </span>
                    <span
                      className={
                        state.problem ? "text-destructive" : "text-muted-foreground sm:shrink-0"
                      }
                    >
                      {state.label}
                    </span>
                  </li>
                );
              })}
            </ul>
            <p className="text-sm text-muted-foreground">
              The destination&apos;s page shows each table&apos;s progress, and what to do should
              one stop.
            </p>
          </StepCard>
        )}

        <CardContent className="flex flex-wrap items-center justify-between gap-3 border-t pt-4">
          {step === setupStep ? (
            <Button type="button" variant="outline" asChild>
              <Link to={page}>Finish later</Link>
            </Button>
          ) : (
            <Button
              type="button"
              variant="outline"
              disabled={check.isPending}
              onClick={() => {
                check.reset();
                setStep(step - 1);
              }}
            >
              Back
            </Button>
          )}
          {step === setupStep && (
            <Button type="button" disabled={!destination.setup} onClick={verify}>
              I ran it
            </Button>
          )}
          {step === verifyStep &&
            (ok && !checking ? (
              <Button
                type="button"
                onClick={() => {
                  setStep(startStep);
                }}
              >
                Continue
              </Button>
            ) : (
              <Button type="button" disabled={checking} onClick={verify}>
                {checking ? "Checking" : "Check again"}
              </Button>
            ))}
          {step === startStep && (
            <Button asChild>
              <Link to={page}>Open destination</Link>
            </Button>
          )}
        </CardContent>
      </Card>
    </Page>
  );
}
