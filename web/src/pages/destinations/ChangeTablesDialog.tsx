import { useState } from "react";
import { errorText, type Destination, type TableRef } from "@/api/client";
import { useChangeDestination, useDestinationTables } from "@/api/queries";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { tableKey, tableName } from "@/lib/tables";
import { DestinationTablePicker } from "@/pages/destinations/DestinationTablePicker";
import { wideDialog } from "@/pages/sources/AddTablesDialog";

/**
 * A button that opens the dialog to change the tables, or a custom source's
 * topics, a destination delivers: of its source's, those added land from
 * the start, and those removed keep their warehouse tables.
 */
export function ChangeTablesDialog({
  destination,
  max,
}: {
  destination: Destination;
  max: number;
}) {
  const [open, setOpen] = useState(false);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button size="sm" variant="outline">
          {destination.sourceKind === "custom" ? "Change topics" : "Change tables"}
        </Button>
      </DialogTrigger>
      <DialogContent className={wideDialog}>
        {open && (
          <ChangeTables
            destination={destination}
            max={max}
            onChanged={() => {
              setOpen(false);
            }}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function ChangeTables({
  destination,
  max,
  onChanged,
}: {
  destination: Destination;
  max: number;
  onChanged: () => void;
}) {
  const custom = destination.sourceKind === "custom";
  const noun = custom ? "topic" : "table";
  const tables = useDestinationTables(destination.source);
  const change = useChangeDestination(destination.name);
  const current = destination.tables.map((t) => ({ schema: t.schema, name: t.name }));
  const [picked, setPicked] = useState<TableRef[]>(current);
  // Tables the source no longer syncs, or topics it no longer lists, are
  // not to be had, so saving drops them.
  const listed = tables.data && new Set(tables.data.map(tableKey));
  const chosen = listed ? picked.filter((t) => listed.has(tableKey(t))) : picked;
  const gone = listed ? current.filter((t) => !listed.has(tableKey(t))) : [];
  const before = new Set(current.map(tableKey));
  const after = new Set(chosen.map(tableKey));
  const added = chosen.filter((t) => !before.has(tableKey(t))).length;
  const removed = current.filter((t) => !after.has(tableKey(t))).length;
  return (
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        change.mutate(custom ? { topics: chosen.map((t) => t.name) } : { tables: chosen }, {
          onSuccess: onChanged,
        });
      }}
    >
      <DialogHeader>
        <DialogTitle>
          {custom ? "Topics" : "Tables"} of {destination.name}
        </DialogTitle>
        <DialogDescription>
          {custom
            ? "A topic you add lands from when it joined the source: the messages it holds since first, then each one written. One you remove stops catching up, and its warehouse table stays, with its rows."
            : "A table you add lands from the start: its rows first, then its changes. One you remove stops catching up, and its warehouse table stays, with its rows."}
        </DialogDescription>
      </DialogHeader>
      {tables.isPending && (
        <p role="status" className="text-sm text-muted-foreground">
          Listing the source&apos;s {noun}s
        </p>
      )}
      {tables.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(tables.error)}
        </p>
      )}
      {tables.data && (
        <DestinationTablePicker
          tables={tables.data}
          selected={chosen}
          onChange={setPicked}
          max={max}
          noun={noun}
        />
      )}
      {gone.length > 0 && (
        <p className="text-sm text-muted-foreground">
          The source no longer {custom ? "writes" : "syncs"} {gone.map(tableName).join(", ")}, so
          saving removes {gone.length === 1 ? "it" : "them"} too.
        </p>
      )}
      {change.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(change.error)}
        </p>
      )}
      <DialogFooter>
        <DialogClose asChild>
          <Button type="button" variant="outline">
            Cancel
          </Button>
        </DialogClose>
        <Button
          type="submit"
          disabled={
            !tables.data ||
            (added === 0 && removed === 0) ||
            chosen.length === 0 ||
            change.isPending
          }
        >
          {change.isPending ? "Saving" : changeLabel(added, removed, noun)}
        </Button>
      </DialogFooter>
    </form>
  );
}

/** What saving does: add 2 tables, remove 1 topic. */
function changeLabel(added: number, removed: number, noun: "table" | "topic"): string {
  const tables = (n: number) => `${String(n)} ${noun}${n === 1 ? "" : "s"}`;
  if (added > 0 && removed > 0) {
    return `Add ${tables(added)}, remove ${tables(removed)}`;
  }
  if (removed > 0) {
    return `Remove ${tables(removed)}`;
  }
  return added > 0 ? `Add ${tables(added)}` : "Save";
}
