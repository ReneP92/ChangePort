import { describe, expect, test } from "bun:test";
import type { Topic } from "@/api/client";
import { someTopics, unpickableTopic } from "@/lib/customSources";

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

describe("someTopics", () => {
  test("names the first topics, and counts the rest", () => {
    expect(someTopics(["orders"])).toEqual({ named: ["orders"], more: 0 });
    expect(someTopics(["a", "b", "c"])).toEqual({ named: ["a", "b", "c"], more: 0 });
    expect(someTopics(["a", "b", "c", "d", "e"])).toEqual({ named: ["a", "b", "c"], more: 2 });
  });
});
