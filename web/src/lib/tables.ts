import type { DestinationTable, SourceTable, TableRef } from "@/api/client";

/** Identifies a table by schema and name, which may both hold dots. */
export function tableKey(table: TableRef): string {
  return JSON.stringify([table.schema, table.name]);
}

/**
 * A table as people read it: public.orders, or a custom source's topic,
 * which a destination delivers as a table of no schema, as its name: orders.
 */
export function tableName(table: TableRef): string {
  return table.schema === "" ? table.name : `${table.schema}.${table.name}`;
}

/** Why a table cannot be picked, or null. */
export function unpickable(table: SourceTable): string | null {
  if (!table.keyed) {
    return table.reason ?? "It has no primary key Changeport can sync it by.";
  }
  return table.topicProblem ?? null;
}

/** The chosen tables whose row-level security hides rows from the source's role. */
export function chosenWithRowSecurity(tables: SourceTable[], chosen: TableRef[]): TableRef[] {
  const secured = new Set(tables.filter((table) => table.rowSecurity).map(tableKey));
  return chosen.filter((table) => secured.has(tableKey(table)));
}

/**
 * Why a table cannot be chosen beside the chosen ones, by name such as
 * public.orders, or null: it cannot be delivered, or another table that
 * lands in its warehouse table is chosen.
 */
export function unchoosable(table: DestinationTable, chosen: Set<string>): string | null {
  if (!table.available) {
    return table.reason ?? "A destination cannot deliver it.";
  }
  const rival = table.sharesWarehouseTableWith?.find((name) => chosen.has(name));
  if (rival) {
    return `It would land in ${table.warehouseTable} too, as ${rival} does, which is chosen.`;
  }
  return null;
}
