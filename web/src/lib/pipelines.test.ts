import { describe, expect, test } from "bun:test";
import type { TopologyPipeline, TopologyWarehouseTable } from "@/api/client";
import { formatPerSecond, pipelineRows, sourceHop, warehouseHop } from "@/lib/pipelines";

const warehouse: TopologyWarehouseTable = {
  destination: "lake",
  name: "ORDERS",
  state: "Merging",
  paused: false,
  behindSeconds: 4,
  behind: false,
  intervalSeconds: 60,
  rowsPerSecond: 10,
  bytesPerSecond: 4000,
};

function pipeline(extra: Partial<TopologyPipeline> = {}): TopologyPipeline {
  return {
    source: "shop",
    schema: "public",
    table: "orders",
    topic: "shop.public.orders",
    sourceState: "Streaming",
    snapshot: "Done",
    sourceBehindSeconds: 2,
    sourceBehind: false,
    changesPerSecond: 12,
    bytesPerSecond: 4800,
    warehouseTables: [warehouse],
    ...extra,
  };
}

describe("a pipeline's hops", () => {
  test("say how far behind each is, and whether more than the customer allows", () => {
    expect(sourceHop(pipeline())).toEqual({ text: "2 seconds behind", tone: "ok" });
    expect(sourceHop(pipeline({ sourceBehindSeconds: 1200, sourceBehind: true }))).toEqual({
      text: "20 minutes behind",
      tone: "behind",
    });
    expect(warehouseHop(warehouse)).toEqual({ text: "4 seconds behind", tone: "ok" });
    expect(sourceHop(pipeline({ sourceBehindSeconds: 0.4 })).text).toBe("under a second behind");
    expect(warehouseHop({ ...warehouse, behindSeconds: 7200, behind: true })).toEqual({
      text: "2 hours behind",
      tone: "behind",
    });
  });

  test("stay behind while a table copies its rows, or loads its first", () => {
    expect(
      sourceHop(pipeline({ snapshot: "Running", sourceBehindSeconds: 7200, sourceBehind: true })),
    ).toEqual({ text: "copying its rows, 2 hours behind", tone: "behind" });
    const loading: TopologyWarehouseTable = { ...warehouse, state: "Loading", behind: true };
    delete loading.behindSeconds;
    expect(warehouseHop(loading)).toEqual({ text: "loading first rows", tone: "behind" });
  });

  test("say what holds them up", () => {
    expect(sourceHop(pipeline({ sourceState: "Failed" })).tone).toBe("problem");
    expect(sourceHop(pipeline({ sourceState: "Stopped" })).text).toBe("source paused");
    expect(sourceHop(pipeline({ snapshot: "Running" })).text).toBe("copying its rows");
    expect(warehouseHop({ ...warehouse, state: "Stopped" })).toEqual({
      text: "stopped",
      tone: "problem",
    });
    expect(warehouseHop({ ...warehouse, paused: true, behind: true }).text).toBe(
      "destination paused",
    );
    const loading: TopologyWarehouseTable = { ...warehouse, state: "Loading" };
    delete loading.behindSeconds;
    expect(warehouseHop(loading).text).toBe("loading first rows");
  });
});

describe("pipelineRows", () => {
  test("lists a row per warehouse table, those held up first, linking to where they are", () => {
    const rows = pipelineRows([
      pipeline({ table: "customers", topic: "shop.public.customers", warehouseTables: [] }),
      pipeline({
        warehouseTables: [warehouse, { ...warehouse, destination: "reports", behind: true }],
      }),
      pipeline({
        source: "crm",
        topic: "crm.public.orders",
        sourceState: "Failed",
      }),
    ]);
    expect(rows.map((r) => [r.key, r.status.text, r.to])).toEqual([
      ["crm.public.orders->lake", "source failed", "/sources/crm"],
      [
        "shop.public.orders->reports",
        "4 seconds behind",
        "/destinations/reports#table-public.orders",
      ],
      ["shop.public.customers", "2 seconds behind", "/sources/shop"],
      ["shop.public.orders->lake", "4 seconds behind", "/destinations/lake#table-public.orders"],
    ]);
  });
});

test("formatPerSecond says small rates per minute", () => {
  expect(formatPerSecond(0, "change")).toBe("no changes");
  expect(formatPerSecond(0.05, "row")).toBe("3 rows/min");
  expect(formatPerSecond(1, "row")).toBe("1 row/s");
  expect(formatPerSecond(2.46, "change")).toBe("2.5 changes/s");
  expect(formatPerSecond(1234.4, "change")).toBe("1,234 changes/s");
});
