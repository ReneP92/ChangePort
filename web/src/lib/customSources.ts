import type {
  CustomSource,
  CustomSourceActivity,
  Destination,
  DestinationTableStatus,
  Topic,
} from "@/api/client";
import { exampleEnvironment, type ExampleConnection } from "@/lib/examples";
import { formatAgo, formatDuration, formatRate } from "@/lib/format";

/**
 * Why a custom source cannot write a topic, or null: a Postgres source's
 * topic is that source's alone, and a source's topics keep every message.
 * The console checks the rest, such as the topic's schemas, as it adds it.
 */
export function unpickableTopic(topic: Topic): string | null {
  const postgres = topic.sources.find((source) => source.kind === "postgres");
  if (postgres) {
    return `Postgres source ${postgres.name} writes it, and only that source does.`;
  }
  if (topic.cleanupPolicy.includes("compact")) {
    return "It is compacted, and a source's topics keep every message.";
  }
  return null;
}

/** The environment the custom sources doc's examples read, for a source and one of its topics. */
export function sourceEnvironment(source: ExampleConnection & { registryURL: string }): string {
  return exampleEnvironment(source, [`export SCHEMA_REGISTRY_URL=${source.registryURL}`]);
}

/** How many of a source's topics a list names before counting the rest. */
const namedTopics = 3;

/** The first of a source's topics, which a list names, and how many more it has. */
export function someTopics(topics: string[]): { named: string[]; more: number } {
  return { named: topics.slice(0, namedTopics), more: Math.max(0, topics.length - namedTopics) };
}

/**
 * A custom source's activity in a few words, next to its status in a list: its rate while it
 * writes, and how long it has been idle.
 */
export function activitySummary(activity: CustomSourceActivity, now: number): string | null {
  switch (activity.state) {
    case "writing":
      return formatRate(activity.bytesPerSecond);
    case "idle":
      return activity.lastWriteAt === undefined
        ? "over 30 days"
        : `for ${formatDuration(Math.max(0, now - Date.parse(activity.lastWriteAt)) / 1000)}`;
    default:
      return null;
  }
}

/** What a custom source does now, in a sentence, for its page. */
export function activitySentence(
  activity: CustomSourceActivity,
  user: string,
  now: number,
): string {
  switch (activity.state) {
    case "writing":
      return `Writing ${formatRate(activity.bytesPerSecond)} as user ${user}, over the last 2 minutes.`;
    case "idle":
      if (activity.lastWriteAt === undefined) {
        return `Idle: nothing written as user ${user} in the last 30 days.`;
      }
      return `Idle: nothing written as user ${user} since ${formatMoment(activity.lastWriteAt)}, ${formatAgo(activity.lastWriteAt, now)}.`;
    default:
      return `Waiting for its first write: its programs write its topics as user ${user}, with the schemas their serializers register.`;
  }
}

/** A moment in the viewer's locale, with its date: Dec 20, 2026, 3:42 PM. */
function formatMoment(at: string): string {
  return new Date(at).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

/** The destinations that land a custom source's topics. */
export function destinationsOf(
  destinations: Destination[] | undefined,
  source: CustomSource,
): Destination[] {
  return (destinations ?? []).filter(
    (d) => d.sourceKind === "custom" && d.source === source.name && !d.deleting,
  );
}

/**
 * What a custom source's topic's table waits at for its programs to be put
 * right and the message skipped: the message the table stopped at, or the
 * one its resync's copy waits at; or nothing.
 */
export function messageStop(
  table: DestinationTableStatus,
): { copy: boolean; message: string } | undefined {
  if (table.state === "Stopped" && table.stoppedAt) {
    return { copy: false, message: table.message ?? "" };
  }
  if (table.resync?.state === "Copying" && table.resync.stoppedAt) {
    return { copy: true, message: table.resync.message ?? "" };
  }
  return undefined;
}
