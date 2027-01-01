import type { Alert } from "@/api/client";

/** What each alert is about, in a word or two, for badges. */
const shortNames: Record<string, string> = {
  ConsumerGroupLagHigh: "Behind",
  ConsumerGroupStuck: "Stuck",
  ClientThrottled: "Throttled",
  TopicRequestErrors: "Failing requests",
  ClientRecordErrors: "Failing records",
  SnowflakeTableBehind: "Behind",
  SnowflakeStreamBehind: "Behind",
  SnowflakeTableStopped: "Stopped",
  SnowflakeRowCountsDiffer: "Rows differ",
};

/** When an alert started, for people. */
export function formatSince(startsAt: string): string {
  return new Date(startsAt).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

/** The alerts about a topic, or about a consumer group on a topic. */
export function alertsAbout(
  alerts: Alert[] | undefined,
  about: { topic: string; consumerGroup?: string },
): Alert[] {
  return (alerts ?? []).filter(
    (alert) =>
      alert.topic === about.topic &&
      (about.consumerGroup === undefined
        ? alert.consumerGroup === undefined
        : alert.consumerGroup === about.consumerGroup),
  );
}

/**
 * Whether an alert is about a Snowflake destination and not already shown by
 * its page and the list: not that its tables stopped, which each stopped
 * table says, with why.
 */
export function aboutDestination(destination: string): (alert: Alert) => boolean {
  return (alert) => alert.destination === destination && alert.name !== "SnowflakeTableStopped";
}

/** What an alert is about, in a word or two, for badges. */
export function shortName(name: string): string {
  return shortNames[name] ?? "Alert";
}
