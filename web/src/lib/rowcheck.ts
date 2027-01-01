import type { RowCheckRange, TableRowCheck } from "@/api/client";
import { formatTime } from "@/lib/format";

/** How a table's rows compare in Postgres and Snowflake, in words. */
export interface RowCheckText {
  text: string;
  /** What more helps to know: what a check does now, or why one gave no result. */
  detail?: string;
  /** note is neither fine nor wrong: a known difference, or a table not checked. */
  tone: "ok" | "running" | "problem" | "note";
}

/**
 * Says how a table's rows compare. Matching counts do not prove that the
 * tables are identical, so the text never says so. A check that runs or
 * gives no result never hides a difference found before.
 */
export function rowCheckText(check: TableRowCheck | undefined, now: number): RowCheckText {
  const running = check && runningText(check);
  const result = check && resultText(check, now);
  const say = (said: Omit<RowCheckText, "detail">, ...details: (string | undefined)[]) => {
    const detail = details.filter((d) => d !== undefined).join(" ");
    return { ...said, ...(detail ? { detail } : {}) };
  };
  if (check?.notChecked && !running && check.result !== "Differs") {
    const last = check.matchedAt ? ` · last matched ${formatDay(check.matchedAt, now)}` : "";
    return say({ text: `Not checked${last}`, tone: "note" }, check.notChecked);
  }
  if (!result) {
    return { text: running ?? "Not checked yet", tone: running ? "running" : "note" };
  }
  return say(
    result,
    running,
    !running && check.notChecked ? `Not checked since: ${check.notChecked}` : undefined,
    check.result !== "Differs" && check.savedTable && check.savedUntil
      ? `The copy ${check.savedTable}, saved when the counts differed, stays until ${formatDate(check.savedUntil, now)}.`
      : undefined,
  );
}

function resultText(check: TableRowCheck, now: number): Omit<RowCheckText, "detail"> | undefined {
  const checked = check.checkedAt ? ` · checked ${formatDayTime(check.checkedAt, now)}` : "";
  switch (check.result) {
    case "Match":
      return { text: `${rows(check.postgresRows ?? 0)} in both${checked}`, tone: "ok" };
    case "Known": {
      const known = check.knownRows ?? 0;
      const noticed = check.knownSince ? `, noticed ${formatDay(check.knownSince, now)}` : "";
      return {
        text: `${rows(check.postgresRows ?? 0)}, and ${count(Math.abs(known))} ${known < 0 ? "fewer" : "more"} in Snowflake since the table's partitions changed${noticed}${checked}`,
        tone: "note",
      };
    }
    case "Differs": {
      const difference = check.differenceRows ?? 0;
      return {
        text: `${rows(Math.abs(difference))} ${difference < 0 ? "missing" : "too many"} in Snowflake${checked}`,
        tone: "problem",
      };
    }
    case undefined:
      return undefined;
  }
}

function runningText(check: TableRowCheck): string | undefined {
  switch (check.running) {
    case "Requested":
      return "Check requested, waiting to start";
    case "Counting":
      return `Counting rows${check.percent ? `, about ${String(check.percent)}%` : ""}`;
    case "Landing":
      return "Counted in Postgres, waiting for the next catch-up";
    case "Confirming":
      return "Row counts differ, counting again to be sure";
    case undefined:
      return undefined;
  }
}

/** Which keys a range holds: after 10, up to 20. */
export function rangeText({ after, to }: RowCheckRange): string {
  const parts = [after && `after ${after}`, to && `up to ${to}`].filter(Boolean);
  return parts.length > 0 ? parts.join(", ") : "All keys";
}

const count = (n: number) => n.toLocaleString("en-US");

const rows = (n: number) => `${count(n)} row${n === 1 ? "" : "s"}`;

/** A day without its time: today, yesterday, on December 28. */
function formatDay(at: string, now: number): string {
  const days = daysAgo(at, now);
  return days === 0 ? "today" : days === 1 ? "yesterday" : `on ${formatDate(at, now)}`;
}

/** A day with its time: today at 3:10 AM, on December 28 at 3:10 AM. */
export function formatDayTime(at: string, now: number): string {
  return `${formatDay(at, now)} at ${formatTime(at)}`;
}

/** A date in the viewer's locale, with its year if that is not this one. */
export function formatDate(at: string, now: number): string {
  const date = new Date(at);
  return date.toLocaleDateString(undefined, {
    day: "numeric",
    month: "long",
    ...(date.getFullYear() === new Date(now).getFullYear() ? {} : { year: "numeric" }),
  });
}

function daysAgo(at: string, now: number): number {
  const midnight = (time: number | string) => new Date(time).setHours(0, 0, 0, 0);
  return Math.round((midnight(now) - midnight(at)) / 86_400_000);
}
