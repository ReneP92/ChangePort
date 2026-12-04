import { errorText, type DestinationTableStatus } from "@/api/client";
import { useResyncTable } from "@/api/queries";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { tableName } from "@/lib/tables";

/**
 * The dialog that asks for a table's resync, saying first what it does
 * (docs/snowflake.md, Resyncing a table). It closes once the request is
 * made; the table's row then shows how far the resync is.
 */
export function ResyncTableDialog({
  destination,
  table,
  open,
  onOpenChange,
}: {
  destination: string;
  table: DestinationTableStatus;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const resync = useResyncTable(destination);
  const warehouseTable = table.warehouseTable ?? "its warehouse table";
  const running = table.resync?.state === "Requested" || table.resync?.state === "Copying";
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (!next) {
          resync.reset();
        }
        onOpenChange(next);
      }}
    >
      <DialogContent>
        <DialogHeader>
          <DialogTitle className="[overflow-wrap:anywhere]">Resync {tableName(table)}?</DialogTitle>
          <DialogDescription>
            The warehouse table ends with the source table&apos;s rows as they are, and stays
            readable throughout.
          </DialogDescription>
        </DialogHeader>
        <ol className="flex list-decimal flex-col gap-2 pl-5 text-sm leading-snug marker:text-muted-foreground">
          <li>
            The source copies the table again, reading it without locking it, as it did the first
            time. Everything else that reads its topic, other destinations among them, gets its rows
            again.
          </li>
          <li>
            A fresh copy catches up beside <code className="break-all">{warehouseTable}</code>,
            which keeps its rows and keeps merging changes meanwhile.
          </li>
          <li>
            Then the copy replaces the rows of <code className="break-all">{warehouseTable}</code>{" "}
            in one step. The table itself stays, with its grants and policies; rows deleted before
            the resync are no longer kept as deleted rows.
          </li>
        </ol>
        <p className="text-sm text-muted-foreground">
          {running
            ? "A resync of the table is under way: resyncing again starts it over."
            : "The copy uses the destination's warehouse, as the first copy did."}
        </p>
        {resync.error && (
          <p role="alert" className="text-sm text-destructive">
            {errorText(resync.error)}
          </p>
        )}
        <DialogFooter>
          <DialogClose asChild>
            <Button type="button" variant="outline">
              Cancel
            </Button>
          </DialogClose>
          <Button
            disabled={resync.isPending}
            onClick={() => {
              resync.mutate(
                { schema: table.schema, name: table.name },
                {
                  onSuccess: () => {
                    onOpenChange(false);
                  },
                },
              );
            }}
          >
            {resync.isPending ? "Asking" : "Resync table"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
