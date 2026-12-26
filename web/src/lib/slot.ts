import type { SlotHealth } from "@/api/client";
import { formatSince } from "@/lib/format";

/**
 * Whether the source reads its replication slot: a source that hangs stays
 * connected to the slot and reads nothing.
 */
export function slotReading(
  { active, behindSince }: Pick<SlotHealth, "active" | "behindSince">,
  now: number = Date.now(),
): string {
  if (!behindSince) {
    return active ? "Yes" : "No";
  }
  const since = formatSince(behindSince, now);
  return active ? `Connected, but not reading since ${since}` : `Not since ${since}`;
}
