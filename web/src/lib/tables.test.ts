import { expect, test } from "bun:test";
import type { SourceTable } from "@/api/client";
import { chosenWithRowSecurity } from "@/lib/tables";

const table = (schema: string, name: string, rowSecurity: boolean): SourceTable => ({
  schema,
  name,
  rowSecurity,
  partitioned: false,
  estimatedRows: 10,
  readable: true,
  keyed: true,
  topic: `shop.${schema}.${name}`,
});

test("finds the chosen tables whose row-level security hides rows", () => {
  const tables = [
    table("public", "orders", true),
    table("public", "notes", true),
    table("public", "customers", false),
    table("billing", "orders", false),
  ];
  const chosen = [
    { schema: "public", name: "orders" },
    { schema: "public", name: "customers" },
    { schema: "billing", name: "orders" },
  ];
  expect(chosenWithRowSecurity(tables, chosen)).toEqual([{ schema: "public", name: "orders" }]);
  expect(chosenWithRowSecurity([], chosen)).toEqual([]);
});
