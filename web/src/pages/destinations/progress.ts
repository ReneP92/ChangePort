import type { Destination, DestinationTableStatus, TableResync } from "@/api/client";
import { formatAgo, formatDuration } from "@/lib/format";

/**
 * Whether a destination still waits for its account to pass the checks
 * before it first lands rows; one that has landed rows and fails them
 * since, as after a change of its tables, is not being set up.
 */
export function settingUp(destination: Destination): boolean {
  const landed = destination.tables.some((t) => t.rowsMerged > 0 || t.latestChangeAt);
  return destination.phase === "Pending" && destination.reason === "NotChecked" && !landed;
}

/** A table's state in words, and whether it needs the customer. */
export const tableStates: Record<
  DestinationTableStatus["state"],
  { label: string; problem: boolean }
> = {
  Pending: { label: "Waiting", problem: false },
  Refused: { label: "Refused", problem: true },
  Creating: { label: "Creating its table", problem: false },
  Loading: { label: "Loading first rows", problem: false },
  Merging: { label: "Merging", problem: false },
  Stopped: { label: "Stopped", problem: true },
};

/**
 * How many seconds a table is behind its source at most: since it last held
 * every change its source had made. Null when it has not caught up since
 * the sink started, or the console cannot tell.
 */
export function behind(table: DestinationTableStatus, now: number): number | null {
  if (!table.caughtUpAt) {
    return null;
  }
  return Math.max(0, (now - Date.parse(table.caughtUpAt)) / 1000);
}

/**
 * How far the furthest behind of a destination's tables is, leaving out
 * the refused ones, which it does not deliver; null when none has caught
 * up yet.
 */
export function furthestBehind(destination: Destination, now: number): number | null {
  let furthest: number | null = null;
  for (const table of destination.tables) {
    const seconds = table.state === "Refused" ? null : behind(table, now);
    if (seconds !== null && (furthest === null || seconds > furthest)) {
      furthest = seconds;
    }
  }
  return furthest;
}

/** How far behind, for people: under a minute, 12 minutes, 3 hours. */
export function formatBehind(seconds: number): string {
  return seconds < 60 ? "Under a minute" : formatDuration(seconds);
}

/**
 * How far a table's resync is, in words: what it waits for, how many rows
 * the source has copied again, or when it was done.
 */
export function resyncNote(resync: TableResync, now: number): string {
  const doing = resync.automatic ? "Copying the table anew" : "Resyncing";
  switch (resync.state) {
    case "Requested":
      return "Resync requested: waiting for the destination's sink to start it.";
    case "Copying":
      if (resync.message) {
        return `${doing}. ${resync.message}`;
      }
      if (resync.rowsCopied !== undefined && resync.rowsEstimated) {
        return `${doing}: the source copied ${resync.rowsCopied.toLocaleString("en-US")} of about ${resync.rowsEstimated.toLocaleString("en-US")} rows.`;
      }
      return `${doing}: the source copies the table again.`;
    case "Done": {
      const ago = resync.finishedAt ? ` ${formatAgo(resync.finishedAt, now)}` : "";
      return resync.automatic
        ? `Copied anew from the source${ago}, as its topic no longer held the first copy of its rows.`
        : `Resynced${ago}.`;
    }
    case "Failed":
      return `The resync failed. ${resync.message ?? ""}`.trim();
  }
}
