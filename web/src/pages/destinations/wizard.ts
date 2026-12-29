import type { Destination, NewDestination, SourceKind, TableRef } from "@/api/client";
import { paceChange } from "@/pages/destinations/pace";

/** What an admin has entered of a new destination. */
export interface Draft {
  name: string;
  source: string;
  account: string;
  database: string;
  schema: string;
  warehouse: string;
  tables: TableRef[];
  /** A choice of paceChoices. */
  pace: string;
}

/** The destination to create from a draft, of a custom source's topics or of tables. */
export function newDestination(draft: Draft, custom: boolean): NewDestination {
  return {
    name: draft.name,
    source: draft.source,
    account: draft.account.trim(),
    database: draft.database.trim(),
    schema: draft.schema.trim(),
    warehouse: draft.warehouse.trim(),
    ...(custom ? { topics: draft.tables.map((t) => t.name) } : { tables: draft.tables }),
    ...paceChange(draft.pace),
  };
}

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
