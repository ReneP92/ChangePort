import type { Destination, SourceKind } from "@/api/client";

/**
 * The steps of adding a Snowflake destination, in order: the first two on
 * the new destination's page, the rest on its setup page, once it exists.
 * A Postgres source's destination delivers tables, a custom source's topics.
 */
export function wizardSteps(kind: SourceKind | undefined): string[] {
  return [
    "Connect",
    kind === "custom" ? "Choose topics" : "Choose tables",
    "Run the setup SQL",
    "Verify",
    "Start",
  ];
}

/** The steps of the setup page. */
export const setupStep = 2;
export const verifyStep = 3;
export const startStep = 4;

/**
 * The step the setup page opens on: the SQL when asked for it; the checks
 * while those already run once are running again, as when the page is
 * reloaded after "I ran it"; the start once they pass; else the SQL. A new
 * destination's first checks, which run before the customer can have run
 * the SQL, leave it on the SQL.
 */
export function initialStep(destination: Destination, wantSQL: boolean): number {
  if (wantSQL) {
    return setupStep;
  }
  if (destination.checking) {
    return destination.checks ? verifyStep : setupStep;
  }
  return destination.checks?.ok ? startStep : setupStep;
}

/** About how many credits a month a pace uses, for people. */
export function formatCredits(credits: number): string {
  if (credits < 1) {
    return "Under a credit a month";
  }
  return `About ${credits.toLocaleString("en-US")} credits a month`;
}
