import { describe, expect, test } from "bun:test";
import type { Topology, TopologyPipeline } from "@/api/client";
import {
  groupID,
  layoutTopology,
  maxTopics,
  sourceTableID,
  topicID,
  unreportedID,
  warehouseTableID,
} from "@/lib/topology";

const format = { rate: (b: number) => `${String(b)} B/s`, lag: (s: number) => `${String(s)}s` };

const topology: Topology = {
  producers: [
    {
      id: "User:admin/payments-api",
      clientId: "payments-api",
      principal: "User:admin",
      bytesPerSecond: 20,
    },
    {
      id: "User:admin/checkout",
      clientId: "checkout",
      principal: "User:admin",
      bytesPerSecond: 900,
    },
  ],
  topics: [
    {
      name: "orders",
      bytesInPerSecond: 900,
      bytesOutPerSecond: 800,
      unreportedBytesInPerSecond: 0,
    },
    {
      name: "payments",
      bytesInPerSecond: 500,
      bytesOutPerSecond: 0,
      unreportedBytesInPerSecond: 480,
    },
    { name: "idle", bytesInPerSecond: 0, bytesOutPerSecond: 0, unreportedBytesInPerSecond: 0 },
  ],
  groups: [
    { name: "billing", members: 2, lagSeconds: 300, lagMessages: 40 },
    { name: "fresh", members: 1 },
    { name: "gone", members: 0, lagSeconds: 3, lagMessages: 0 },
  ],
  writes: [
    { producer: "User:admin/checkout", topic: "orders", bytesPerSecond: 900 },
    { producer: "User:admin/payments-api", topic: "payments", bytesPerSecond: 20 },
  ],
  reads: [
    {
      group: "billing",
      topic: "orders",
      bytesPerSecond: 800,
      lagSeconds: 300,
      lagMessages: 40,
      capped: false,
    },
  ],
  pipelines: [],
};

/** A table of source shop, streaming, delivered nowhere. */
function pipeline(table: string, extra: Partial<TopologyPipeline> = {}): TopologyPipeline {
  return {
    source: "shop",
    schema: "public",
    table,
    topic: `shop.public.${table}`,
    sourceState: "Streaming",
    snapshot: "Done",
    sourceBehindSeconds: 2,
    sourceBehind: false,
    changesPerSecond: 12,
    bytesPerSecond: 4800,
    warehouseTables: [],
    ...extra,
  };
}

const sourceTopic = (table: string, bytesInPerSecond: number) => ({
  name: `shop.public.${table}`,
  bytesInPerSecond,
  bytesOutPerSecond: 0,
  unreportedBytesInPerSecond: 0,
  source: "shop",
});

describe("layoutTopology", () => {
  test("places producers, topics and groups in columns, with edges between them", () => {
    const layout = layoutTopology(topology, 900, format);
    const column = (kind: string) =>
      layout.nodes
        .filter((node) => node.kind === kind)
        .map((node) => `${node.label}@${String(node.y)}`);
    // Producers and groups in the order of their topics, the busiest first.
    expect(column("topic")).toEqual(["orders@0", "payments@56"]);
    expect(column("producer")).toEqual(["checkout@0", "payments-api@56"]);
    expect(column("unreported")).toEqual(["Clients without telemetry@112"]);
    // A group with members shows before it commits; one without members
    // and offsets on no shown topic does not.
    expect(column("group")).toEqual(["billing@0", "fresh@56"]);
    expect(layout.nodes.find((node) => node.id === groupID("billing"))?.detail).toBe(
      "2 members, 300s",
    );
    expect(layout.nodes.find((node) => node.id === groupID("fresh"))?.detail).toBe(
      "1 member, no offsets yet",
    );
    expect(layout.edges.map((edge) => edge.id)).toEqual([
      `User:admin/checkout->${topicID("orders")}`,
      `User:admin/payments-api->${topicID("payments")}`,
      `${unreportedID}->${topicID("payments")}`,
      `${topicID("orders")}->${groupID("billing")}`,
    ]);
    expect(layout.idleTopics).toBe(1);
    expect(layout.moreTopics).toBe(0);
    // Three columns across the width, and rows down to the last node.
    const [producer, topic, group] = ["checkout", "orders", "billing"].map((label) =>
      layout.nodes.find((node) => node.label === label),
    );
    expect(producer?.x).toBe(0);
    expect((topic?.x ?? 0) + (topic?.width ?? 0) + 72).toBe(group?.x ?? -1);
    expect(layout.height).toBe(3 * 44 + 2 * 12);
  });

  test("names the custom source a producer writes for, and leads to it", () => {
    const layout = layoutTopology(
      {
        ...topology,
        producers: topology.producers.map((p) =>
          p.clientId === "payments-api"
            ? {
                ...p,
                principal: "User:source-pay",
                source: "pay",
                id: "User:source-pay/payments-api",
              }
            : p,
        ),
        writes: topology.writes.map((w) =>
          w.topic === "payments" ? { ...w, producer: "User:source-pay/payments-api" } : w,
        ),
      },
      900,
      format,
    );
    const producers = layout.nodes.filter((node) => node.kind === "producer");
    expect(producers.map(({ label, detail, to }) => ({ label, detail, to }))).toEqual([
      { label: "checkout", detail: "admin, 900 B/s", to: undefined },
      { label: "payments-api", detail: "Source pay, 20 B/s", to: "/sources/pay" },
    ]);
    expect(producers[1]?.title).toBe("payments-api, a program of custom source pay: 20 B/s");
  });

  test("shows the busiest topics up to its limit", () => {
    const many: Topology = {
      ...topology,
      topics: Array.from({ length: maxTopics + 5 }, (_, i) => ({
        name: `t${String(i)}`,
        bytesInPerSecond: i + 1,
        bytesOutPerSecond: 0,
        unreportedBytesInPerSecond: 0,
      })),
      writes: [],
      reads: [],
    };
    const layout = layoutTopology(many, 900, format);
    expect(layout.nodes.filter((node) => node.kind === "topic")).toHaveLength(maxTopics);
    expect(layout.nodes.some((node) => node.label === "t0")).toBe(false);
    expect(layout.moreTopics).toBe(5);
  });

  test("says a warehouse table's delivery in a few words, and in full in its title", () => {
    const warehouse = {
      destination: "lake",
      name: "ORDERS",
      state: "Merging" as const,
      paused: false,
      delivery: { state: "Waiting" as const, waiting: 240, oldestSeconds: 240 },
      intervalSeconds: 900,
      rowsPerSecond: 3,
      bytesPerSecond: 2000,
    };
    const orders = pipeline("orders", { warehouseTables: [warehouse] });
    const layout = layoutTopology(
      { ...topology, topics: [sourceTopic("orders", 4800)], pipelines: [orders] },
      900,
      format,
    );
    const box = layout.nodes.find((node) => node.id === warehouseTableID(orders, warehouse));
    expect(box?.detail).toBe("lake, about 240 waiting");
    expect(box?.title).toContain("about 240 changes waiting, oldest 4 minutes");
  });

  test("reads each pipeline across, from its source table through its topic to its warehouse table", () => {
    const base = {
      destination: "lake",
      state: "Merging" as const,
      paused: false,
      delivery: { state: "UpToDate" as const },
      intervalSeconds: 60,
      rowsPerSecond: 10,
      bytesPerSecond: 4000,
    };
    const ordersWarehouse = { ...base, name: "ORDERS" };
    // Delivered twice, the second on a row of its own.
    const reportsWarehouse = { ...base, destination: "reports", name: "ORDERS" };
    const orders = pipeline("orders", { warehouseTables: [ordersWarehouse, reportsWarehouse] });
    // Stopped in the warehouse, and quiet at its source.
    const customersWarehouse = {
      ...base,
      name: "CUSTOMERS",
      state: "Stopped" as const,
      message: "A column changed type.",
    };
    const customers = pipeline("customers", {
      changesPerSecond: 0,
      bytesPerSecond: 0,
      warehouseTables: [customersWarehouse],
    });
    // A paused source's table, delivered nowhere.
    const events = pipeline("events", { sourceState: "Stopped", changesPerSecond: 0 });
    // A table whose topic the source has not created yet.
    const fresh = pipeline("fresh", { sourceState: "Pending" });
    const layout = layoutTopology(
      {
        ...topology,
        topics: [
          ...topology.topics,
          sourceTopic("orders", 4800),
          sourceTopic("customers", 0),
          sourceTopic("events", 0),
        ],
        pipelines: [customers, events, fresh, orders],
      },
      900,
      format,
    );
    const node = (id: string) => {
      const found = layout.nodes.find((n) => n.id === id);
      if (!found) {
        throw new Error(`no node ${id}`);
      }
      return found;
    };
    const source = node(sourceTableID(orders));
    const topic = node(topicID(orders.topic));
    const warehouse = node(warehouseTableID(orders, ordersWarehouse));
    // Below the clients, whose producers and clients without telemetry
    // take three rows and groups two, each pipeline has rows of its own,
    // read across: customers, the paused events, then orders.
    expect(source.kind).toBe("sourceTable");
    expect(source.x).toBe(0);
    expect(warehouse.x).toBe(topic.x + topic.width + 72);
    expect(source.y).toBe(warehouse.y);
    expect(source.y).toBe(topic.y);
    expect(node(sourceTableID(customers)).y).toBe(3 * 56);
    expect(source.y).toBe(5 * 56);
    expect(node(warehouseTableID(orders, reportsWarehouse)).y).toBe(6 * 56);
    expect(layout.height).toBe(7 * 44 + 6 * 12);
    expect([source.label, source.detail]).toEqual(["orders", "12 changes/s, 2 seconds behind"]);
    expect([warehouse.label, warehouse.detail]).toEqual(["ORDERS", "lake, up to date"]);
    expect(source.to).toBe("/sources/shop");
    expect(warehouse.to).toBe("/destinations/lake#table-public.orders");
    expect(warehouse.tone).toBeUndefined();
    // Where a pipeline is held up shows on its hop.
    const stopped = node(warehouseTableID(customers, customersWarehouse));
    expect([stopped.detail, stopped.tone]).toEqual(["lake, stopped", "problem"]);
    expect(layout.edges.find((e) => e.to === stopped.id)).toMatchObject({
      tone: "problem",
      bytesPerSecond: 4000,
    });
    const paused = node(sourceTableID(events));
    expect([paused.detail, paused.tone]).toEqual(["source paused", "idle"]);
    expect(layout.edges.find((e) => e.from === paused.id)?.tone).toBe("idle");
    // Its topic shows though quiet, as a pipeline's.
    expect(node(topicID(events.topic)).kind).toBe("topic");
    expect(layout.nodes.some((n) => n.id === sourceTableID(fresh))).toBe(false);
    expect(layout.edges.map((e) => e.id)).toContain(
      `${sourceTableID(orders)}->${topicID(orders.topic)}`,
    );
  });
});
