import type { ReactNode } from "react";
import { errorText, type DestinationTableStatus } from "@/api/client";
import { useResyncTable, useTopics } from "@/api/queries";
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
import { formatRetention } from "@/lib/format";
import { tableName } from "@/lib/tables";

/**
 * The dialog that asks for a table's resync, saying first what it does
 * (docs/snowflake.md, Resyncing a table): a Postgres source copies the
 * table again, and a custom source's topic is read again, so that what
 * lands is what the topic still holds. It closes once the request is made;
 * the table's row then shows how far the resync is.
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
  const topic = table.schema === "";
  const topics = useTopics(open && topic);
  const retention = topics.data?.find((t) => t.name === table.name)?.retentionMs;
  const warehouseTable = table.warehouseTable ?? "its warehouse table";
  const running = table.resync?.state === "Requested" || table.resync?.state === "Copying";
  const warehouse = <code className="[overflow-wrap:anywhere]">{warehouseTable}</code>;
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
            {topic
              ? "The warehouse table ends with the rows of what the topic still holds, and stays readable throughout."
              : "The warehouse table ends with the source table's rows as they are, and stays readable throughout."}
          </DialogDescription>
        </DialogHeader>
        {topic ? (
          <ol className="flex list-decimal flex-col gap-2 pl-5 text-sm leading-snug marker:text-muted-foreground">
            <li>
              A fresh copy reads the topic again beside {warehouse}, from where it joined the
              source, or from its oldest message if that is later. {warehouse} keeps its rows and
              keeps merging messages meanwhile.
            </li>
            <li>
              Then the copy replaces the rows of {warehouse} in one step. The table itself stays,
              with its grants and policies.
            </li>
          </ol>
        ) : (
          <ResyncSteps warehouse={warehouse} />
        )}
        {topic && (
          <p className="text-sm leading-snug">
            {retention === undefined
              ? topics.data
                ? "The topic keeps its messages forever, so the copy reads every one written since it joined."
                : "The topic keeps its messages for its retention."
              : `The topic keeps its messages for ${formatRetention(retention)}.`}{" "}
            A row whose last message is older than that is gone after the resync, deleted rows among
            them.
          </p>
        )}
        <p className="text-sm text-muted-foreground">
          {running
            ? "A resync of the table is under way: resyncing again starts it over."
            : topic
              ? "The copy uses the destination's warehouse."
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

/** What a Postgres table's resync does, step by step. */
function ResyncSteps({ warehouse }: { warehouse: ReactNode }) {
  return (
    <ol className="flex list-decimal flex-col gap-2 pl-5 text-sm leading-snug marker:text-muted-foreground">
      <li>
        The source copies the table again, reading it without locking it, as it did the first time.
        Everything else that reads its topic, other destinations among them, gets its rows again.
      </li>
      <li>
        A fresh copy catches up beside {warehouse}, which keeps its rows and keeps merging changes
        meanwhile.
      </li>
      <li>
        Then the copy replaces the rows of {warehouse} in one step. The table itself stays, with its
        grants and policies; rows deleted before the resync are no longer kept as deleted rows.
      </li>
    </ol>
  );
}
