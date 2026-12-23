import { errorText, type DestinationTableStatus, type MessagePlace } from "@/api/client";
import { useSkipMessage } from "@/api/queries";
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

/**
 * The dialog that skips the message a custom source's topic stopped its
 * table at, or its resync's copy waits at (docs/snowflake.md, Messages that
 * break the rules), saying first that it never lands. It closes once the
 * skip is recorded; the table or the copy then goes on at its next
 * catch-up.
 */
export function SkipMessageDialog({
  destination,
  table,
  at,
  copy = false,
  open,
  onOpenChange,
}: {
  destination: string;
  table: DestinationTableStatus;
  at: MessagePlace;
  /** Whether the resync's copy waits at the message, not the table. */
  copy?: boolean;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <SkipMessage
          destination={destination}
          table={table}
          at={at}
          copy={copy}
          onSkipped={() => {
            onOpenChange(false);
          }}
        />
      </DialogContent>
    </Dialog>
  );
}

function SkipMessage({
  destination,
  table,
  at,
  copy,
  onSkipped,
}: {
  destination: string;
  table: DestinationTableStatus;
  at: MessagePlace;
  copy: boolean;
  onSkipped: () => void;
}) {
  const skip = useSkipMessage(destination);
  return (
    <SkipMessageForm
      table={table}
      at={at}
      copy={copy}
      pending={skip.isPending}
      error={skip.error}
      onSkip={() => {
        skip.mutate(
          { topic: table.name, partition: at.partition, offset: at.offset },
          { onSuccess: onSkipped },
        );
      }}
    />
  );
}

/** What skipping the message does, and the button that skips it. */
export function SkipMessageForm({
  table,
  at,
  copy = false,
  pending,
  error,
  onSkip,
}: {
  table: DestinationTableStatus;
  at: MessagePlace;
  copy?: boolean;
  pending: boolean;
  error: Error | null;
  onSkip: () => void;
}) {
  return (
    <>
      <DialogHeader>
        <DialogTitle>Skip this message?</DialogTitle>
        <DialogDescription className="[overflow-wrap:anywhere]">
          Partition {at.partition}, offset {at.offset.toLocaleString("en-US")} of topic {table.name}
          .
        </DialogDescription>
      </DialogHeader>
      <ul className="flex list-disc flex-col gap-2 pl-5 text-sm leading-snug marker:text-muted-foreground">
        <li>
          The message never lands, now or in a resync: the destination records the skip, and{" "}
          {copy ? "the resync's copy goes on" : "the table resumes"} from the next message at its
          next catch-up.
        </li>
        <li>
          If its program meant it as a change of a row, the warehouse table won&apos;t have it. A
          later message of the same key puts the row right.
        </li>
        <li>Fix what wrote it first, or the next such message stops the table again.</li>
      </ul>
      {error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(error)}
        </p>
      )}
      <DialogFooter>
        <DialogClose asChild>
          <Button type="button" variant="outline">
            Cancel
          </Button>
        </DialogClose>
        <Button variant="destructive" disabled={pending} onClick={onSkip}>
          {pending ? "Skipping" : "Skip message"}
        </Button>
      </DialogFooter>
    </>
  );
}
