import { describe, expect, test } from "bun:test";
import type { DestinationTableStatus, Topic } from "@/api/client";
import customSourceExamples from "@/lib/custom-source-examples.json";
import {
  activitySentence,
  activitySummary,
  messageStop,
  someTopics,
  sourceEnvironment,
  unpickableTopic,
} from "@/lib/customSources";

const topic = (extra: Partial<Topic> = {}): Topic => ({
  name: "orders",
  partitions: 3,
  replicationFactor: 1,
  tiered: true,
  cleanupPolicy: "delete",
  sources: [],
  ...extra,
});

describe("unpickableTopic", () => {
  test("lets a custom source write a topic of the customer's, or another custom source's", () => {
    expect(unpickableTopic(topic())).toBeNull();
    expect(unpickableTopic(topic({ sources: [{ name: "pos", kind: "custom" }] }))).toBeNull();
  });
  test("keeps a Postgres source's topic and a compacted one", () => {
    expect(unpickableTopic(topic({ sources: [{ name: "shop", kind: "postgres" }] }))).toBe(
      "Postgres source shop writes it, and only that source does.",
    );
    expect(unpickableTopic(topic({ cleanupPolicy: "compact" }))).toBe(
      "It is compacted, and a source's topics keep every message.",
    );
  });
});

describe("sourceEnvironment", () => {
  test("sets what the doc's examples read, with the password from client.properties", () => {
    expect(
      sourceEnvironment({
        bootstrap: "bootstrap.acme.kafka.changeport.io:9094",
        username: "source-shop-app",
        registryURL: "https://registry.acme.kafka.changeport.io",
        topic: "orders",
      }),
    ).toBe(
      [
        "export KAFKA_BOOTSTRAP=bootstrap.acme.kafka.changeport.io:9094",
        "export KAFKA_USERNAME=source-shop-app",
        `export KAFKA_PASSWORD="$(sed -n 's/.*password="\\([^"]*\\)".*/\\1/p' client.properties)"`,
        "export SCHEMA_REGISTRY_URL=https://registry.acme.kafka.changeport.io",
        "export TOPIC=orders",
      ].join("\n"),
    );
  });

  test("sets every variable the examples read", () => {
    const set = sourceEnvironment({ bootstrap: "b", username: "u", registryURL: "r", topic: "t" });
    const names = [...set.matchAll(/^export (\w+)=/gm)].map((match) => match[1]);
    for (const example of customSourceExamples) {
      const read = new Set(
        [...example.code.matchAll(/\b(KAFKA_[A-Z]+|SCHEMA_REGISTRY_URL|TOPIC)\b/g)].map(
          (m) => m[1],
        ),
      );
      expect(read.has("TOPIC") && read.has("SCHEMA_REGISTRY_URL")).toBe(true);
      expect([...read].filter((name) => !names.includes(name))).toEqual([]);
    }
  });
});

describe("someTopics", () => {
  test("names the first topics, and counts the rest", () => {
    expect(someTopics(["orders"])).toEqual({ named: ["orders"], more: 0 });
    expect(someTopics(["a", "b", "c"])).toEqual({ named: ["a", "b", "c"], more: 0 });
    expect(someTopics(["a", "b", "c", "d", "e"])).toEqual({ named: ["a", "b", "c"], more: 2 });
  });
});

describe("activity", () => {
  const now = Date.parse("2026-12-20T15:00:00Z");
  const user = "source-shop-app";
  test("a source that writes says its rate", () => {
    const writing = { state: "writing", bytesPerSecond: 2_100_000 } as const;
    expect(activitySummary(writing, now)).toBe("2.1 MB/s");
    expect(activitySentence(writing, user, now)).toBe(
      "Writing 2.1 MB/s as user source-shop-app, over the last 2 minutes.",
    );
  });
  test("an idle source says since when, or that it is longer than the store keeps", () => {
    const idle = { state: "idle", bytesPerSecond: 0, lastWriteAt: "2026-12-20T12:00:00Z" } as const;
    expect(activitySummary(idle, now)).toBe("for 3 hours");
    expect(activitySentence(idle, user, now)).toMatch(
      /^Idle: nothing written as user source-shop-app since .+, 3 hours ago\.$/,
    );
    const long = { state: "idle", bytesPerSecond: 0 } as const;
    expect(activitySummary(long, now)).toBe("over 30 days");
    expect(activitySentence(long, user, now)).toBe(
      "Idle: nothing written as user source-shop-app in the last 30 days.",
    );
  });
  test("a waiting source says so, and has no summary", () => {
    const waiting = { state: "waiting", bytesPerSecond: 0 } as const;
    expect(activitySummary(waiting, now)).toBeNull();
    expect(activitySentence(waiting, user, now)).toStartWith("Waiting for its first write");
  });
});

describe("messageStop", () => {
  const table = (extra: Partial<DestinationTableStatus>): DestinationTableStatus => ({
    schema: "",
    name: "orders",
    state: "Merging",
    rowsMerged: 0,
    resyncable: true,
    checkable: true,
    skippable: false,
    ...extra,
  });
  const message = "The message at partition 1, offset 7 has a key that is not Avro.";

  test("is where the table stopped, or where its resync's copy waits", () => {
    expect(
      messageStop(table({ state: "Stopped", message, stoppedAt: { partition: 1, offset: 7 } })),
    ).toEqual({ copy: false, message });
    expect(
      messageStop(
        table({
          resync: {
            state: "Copying",
            automatic: false,
            message,
            stoppedAt: { partition: 1, offset: 7 },
          },
        }),
      ),
    ).toEqual({ copy: true, message });
  });

  test("is nothing for a stop no skip puts right, or a copy that does not wait", () => {
    expect(messageStop(table({ state: "Stopped", message }))).toBeUndefined();
    expect(
      messageStop(table({ resync: { state: "Copying", automatic: false, message } })),
    ).toBeUndefined();
  });
});
