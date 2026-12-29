import type { Destination, DestinationChange, DestinationOptions } from "@/api/client";
import { formatDuration } from "@/lib/format";

/** One choice of how often a destination's tables catch up. */
export interface PaceChoice {
  value: string;
  label: string;
  /** About how many credits it uses; none for a pace that is no longer offered. */
  cost?: string;
  /** What the cost depends on, to follow it. */
  costDepends?: string;
}

/** The choice of streaming, among those of seconds. */
export const streaming = "streaming";

/** What a customer gives up by streaming, which they read before they choose it. */
export const streamingKeepsNoVersions =
  "Snowflake keeps no earlier versions of a streaming table, so it cannot undo a mistake made in Snowflake. A resync copies the table again from its source, without the rows deleted there or messages Kafka no longer has.";

/**
 * How often a destination's tables may catch up, streaming first, with the
 * pace of the destination, if given, even when it is no longer offered.
 */
export function paceChoices(options: DestinationOptions, destination?: Destination): PaceChoice[] {
  const paces: PaceChoice[] = options.paces.map((pace) => ({
    value: String(pace.intervalSeconds),
    label: pace.label,
    cost: formatCredits(pace.creditsPerMonth),
  }));
  const own = destination && paceValue(destination);
  if (own && own !== streaming && !paces.some((pace) => pace.value === own)) {
    paces.unshift({ value: own, label: everyLabel(destination.intervalSeconds) });
  }
  return [
    {
      value: streaming,
      label: "Streaming",
      cost: formatCredits(options.streaming.creditsPerMonth),
      costDepends: "for a source busy around the clock, less if it has quiet hours",
    },
    ...paces,
  ];
}

const everyLabel = (seconds: number) => `Every ${formatDuration(seconds).replace(/^1 /, "")}`;

/** What to change a destination to for a choice; streaming leaves its pace. */
export function paceChange(value: string): Pick<DestinationChange, "mode" | "intervalSeconds"> {
  return value === streaming
    ? { mode: "Streaming" }
    : { mode: "Batch", intervalSeconds: Number(value) };
}

/** The choice a destination has. */
export function paceValue(destination: Destination): string {
  return destination.mode === "Streaming" ? streaming : String(destination.intervalSeconds);
}

/** About how many credits a month a pace uses, for people. */
function formatCredits(credits: number): string {
  if (credits < 1) {
    return "Under a credit a month";
  }
  return `About ${credits.toLocaleString("en-US")} credits a month`;
}
