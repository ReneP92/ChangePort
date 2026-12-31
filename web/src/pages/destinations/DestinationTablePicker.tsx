import { useId, useState } from "react";
import type { DestinationTable, TableRef } from "@/api/client";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { tableKey, tableName, unchoosable } from "@/lib/tables";
import { cn } from "@/lib/utils";

/** Shows a filter once there are more tables than fit at a glance. */
const filterFrom = 8;

/**
 * The tables of a Postgres source, or the topics of a custom source, to
 * deliver: each with the warehouse table it lands in, and those that cannot
 * be chosen disabled, with the reason.
 */
export function DestinationTablePicker({
  tables,
  selected,
  onChange,
  max,
  noun = "table",
}: {
  tables: DestinationTable[];
  selected: TableRef[];
  onChange: (selected: TableRef[]) => void;
  max: number;
  noun?: "table" | "topic";
}) {
  const nouns = `${noun}s`;
  const id = useId();
  const [filter, setFilter] = useState("");
  const chosen = new Set(selected.map(tableKey));
  const chosenNames = new Set(selected.map(tableName));
  const shown = tables.filter((t) =>
    tableName(t).toLowerCase().includes(filter.trim().toLowerCase()),
  );
  const full = chosen.size >= max;
  const toggle = (table: DestinationTable, on: boolean) => {
    onChange(
      on
        ? [...selected, { schema: table.schema, name: table.name }]
        : selected.filter((t) => tableKey(t) !== tableKey(table)),
    );
  };
  // Every table shown that can be, up to the most a destination delivers.
  const chooseAll = () => {
    const next = [...selected];
    const keys = new Set(chosen);
    const names = new Set(chosenNames);
    for (const table of shown) {
      if (next.length >= max) {
        break;
      }
      if (!keys.has(tableKey(table)) && unchoosable(table, names) === null) {
        next.push({ schema: table.schema, name: table.name });
        keys.add(tableKey(table));
        names.add(tableName(table));
      }
    }
    onChange(next);
  };
  const choosable = shown.some(
    (t) => !chosen.has(tableKey(t)) && unchoosable(t, chosenNames) === null,
  );
  return (
    <div className="flex flex-col gap-3 text-sm">
      {tables.length >= filterFrom && (
        <div className="flex flex-col gap-2">
          <Label htmlFor={`${id}-filter`}>Filter {nouns}</Label>
          <Input
            id={`${id}-filter`}
            type="search"
            autoComplete="off"
            placeholder={noun === "topic" ? "orders" : "public.orders"}
            value={filter}
            onChange={(event) => {
              setFilter(event.target.value);
            }}
          />
        </div>
      )}
      <ul
        aria-label={noun === "topic" ? "Topics" : "Tables"}
        className="flex flex-col divide-y rounded-lg border"
      >
        {shown.map((table) => {
          const key = tableKey(table);
          // Element IDs by position: table names hold characters IDs should not.
          const checkbox = `${id}-table-${String(tables.indexOf(table))}`;
          const checked = chosen.has(key);
          const problem = checked ? null : unchoosable(table, chosenNames);
          const disabled = problem !== null || (!checked && full);
          return (
            <li key={key} className="flex items-start gap-3 px-3 py-2.5">
              <Checkbox
                id={checkbox}
                className="mt-0.5"
                checked={checked}
                disabled={disabled}
                onCheckedChange={(value) => {
                  toggle(table, value === true);
                }}
              />
              <Label
                htmlFor={checkbox}
                className={cn(
                  "flex min-w-0 flex-1 flex-col items-start gap-1 font-normal",
                  disabled && "cursor-not-allowed",
                  problem !== null && "peer-disabled:opacity-100",
                )}
              >
                <span
                  className={cn(
                    "font-medium [overflow-wrap:anywhere]",
                    problem !== null && "text-muted-foreground",
                  )}
                >
                  {tableName(table)}
                </span>
                <span className="leading-snug [overflow-wrap:anywhere] text-muted-foreground">
                  {problem ?? (
                    <>
                      Lands in <code className="text-foreground">{table.warehouseTable}</code>
                    </>
                  )}
                </span>
              </Label>
            </li>
          );
        })}
        {shown.length === 0 && (
          <li className="px-3 py-2.5 text-muted-foreground">
            {tables.length === 0
              ? noun === "topic"
                ? "The source writes no topics yet."
                : "The source syncs no tables yet."
              : `No ${noun} matches the filter.`}
          </li>
        )}
      </ul>
      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <p className="text-muted-foreground" role="status">
          {chosen.size === 0
            ? `No ${noun} chosen yet.`
            : `${String(chosen.size)} ${chosen.size === 1 ? noun : nouns} chosen.`}
          {full && ` A destination delivers at most ${String(max)} ${nouns}.`}
        </p>
        {choosable && !full && (
          <Button type="button" variant="outline" size="sm" onClick={chooseAll}>
            {filter.trim() === "" ? "Choose all" : "Choose all shown"}
          </Button>
        )}
      </div>
    </div>
  );
}
