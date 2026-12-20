import type { Topic } from "@/api/client";
import { passwordVariable } from "@/lib/examples";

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
export function sourceEnvironment(source: {
  bootstrap: string;
  username: string;
  registryURL: string;
  topic: string;
}): string {
  return [
    `export KAFKA_BOOTSTRAP=${source.bootstrap}`,
    `export KAFKA_USERNAME=${source.username}`,
    passwordVariable,
    `export SCHEMA_REGISTRY_URL=${source.registryURL}`,
    `export TOPIC=${source.topic}`,
  ].join("\n");
}

/** How many of a source's topics a list names before counting the rest. */
const namedTopics = 3;

/** The first of a source's topics, which a list names, and how many more it has. */
export function someTopics(topics: string[]): { named: string[]; more: number } {
  return { named: topics.slice(0, namedTopics), more: Math.max(0, topics.length - namedTopics) };
}
