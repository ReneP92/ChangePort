import { describe, expect, test } from "bun:test";
import type { TableDelivery, TopologyPipeline, TopologyWarehouseTable } from "@/api/client";
import { formatPerSecond, pipelineRows, sourceHop, warehouseHop } from "@/lib/pipelines";

const warehouse: TopologyWarehouseTable = {
  destination: "lake",
  name: "ORDERS",
  state: "Merging",
  paused: false,
  delivery: { state: "UpToDate", waiting: 0 },
  intervalSeconds: 60,
  rowsPerSecond: 10,
  bytesPerSecond: 4000,
};

const now = Date.parse("2026-12-25T12:00:00Z");
const late: TableDelivery = { state: "Late", waiting: 1900, caughtUpAt: "2026-12-25T11:08:00Z" };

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
  test("say how far behind the source is, and whether the warehouse table has everything", () => {
    expect(sourceHop(pipeline())).toEqual({ text: "2 seconds behind", tone: "ok" });
    expect(sourceHop(pipeline({ sourceBehindSeconds: 0.4 })).text).toBe("under a second behind");
    expect(sourceHop(pipeline({ sourceBehindSeconds: 240, sourceBehind: true }))).toEqual({
      text: "not reading for 4 minutes",
      tone: "behind",
    });
    expect(warehouseHop(warehouse, now)).toEqual({
      text: "up to date",
      short: "up to date",
      tone: "ok",
    });
    expect(warehouseHop({ ...warehouse, delivery: late }, now)).toEqual({
      text: "late: about 1,900 changes waiting",
      short: "late",
      tone: "behind",
    });
    const unknown = { ...warehouse };
    delete unknown.delivery;
    expect(warehouseHop(unknown, now)).toEqual({ text: "merging", tone: "idle" });
  });

  test("stay behind while a table copies its rows, or loads its first", () => {
    expect(
      sourceHop(pipeline({ snapshot: "Running", sourceBehindSeconds: 7200, sourceBehind: true })),
    ).toEqual({ text: "copying its rows, not reading for 2 hours", tone: "behind" });
    const loading: TopologyWarehouseTable = { ...warehouse, state: "Loading" };
    expect(warehouseHop({ ...loading, delivery: { state: "Late" } }, now)).toEqual({
      text: "loading first rows",
      tone: "behind",
    });
    expect(warehouseHop({ ...loading, delivery: { state: "Starting" } }, now)).toEqual({
      text: "loading first rows",
      tone: "ok",
    });
  });

  test("say what holds them up", () => {
    expect(sourceHop(pipeline({ sourceState: "Failed" })).tone).toBe("problem");
    expect(sourceHop(pipeline({ sourceState: "Stopped" })).text).toBe("source paused");
    expect(sourceHop(pipeline({ snapshot: "Running" })).text).toBe("copying its rows");
    expect(sourceHop(pipeline({ snapshot: "Verifying" })).text).toBe("checking its copied rows");
    expect(warehouseHop({ ...warehouse, state: "Stopped" }, now)).toEqual({
      text: "stopped",
      tone: "problem",
    });
    expect(warehouseHop({ ...warehouse, paused: true }, now).text).toBe("destination paused");
  });
});

describe("pipelineRows", () => {
  test("lists a row per warehouse table, those held up first, linking to where they are", () => {
    const rows = pipelineRows(
      [
        pipeline({ table: "customers", topic: "shop.public.customers", warehouseTables: [] }),
        pipeline({
          warehouseTables: [warehouse, { ...warehouse, destination: "reports", delivery: late }],
        }),
        pipeline({
          source: "crm",
          topic: "crm.public.orders",
          sourceState: "Failed",
        }),
      ],
      now,
    );
    expect(rows.map((r) => [r.key, r.status.text, r.to])).toEqual([
      ["crm.public.orders->lake", "source failed", "/sources/crm"],
      [
        "shop.public.orders->reports",
        "late: about 1,900 changes waiting",
        "/destinations/reports#table-public.orders",
      ],
      ["shop.public.customers", "2 seconds behind", "/sources/shop"],
      ["shop.public.orders->lake", "up to date", "/destinations/lake#table-public.orders"],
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
