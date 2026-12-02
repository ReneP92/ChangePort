import type { Destination, DestinationTableStatus } from "@/api/client";
import { formatDuration } from "@/lib/format";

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
