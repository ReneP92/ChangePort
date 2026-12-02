import { useState } from "react";
import { errorText, type Destination } from "@/api/client";
import type { useDeleteDestination } from "@/api/queries";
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
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";

/**
 * A button that opens the dialog to delete a destination, with its name
 * typed. The page owns the deletion, whose answer, the SQL that removes
 * what the destination left in the account, it shows once the destination
 * and this dialog are gone.
 */
export function DeleteDestinationDialog({
  destination,
  remove,
}: {
  destination: Destination;
  remove: ReturnType<typeof useDeleteDestination>;
}) {
  const [open, setOpen] = useState(false);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button variant="destructive">Delete destination</Button>
      </DialogTrigger>
      <DialogContent>
        {open && <DeleteDestination destination={destination} remove={remove} />}
      </DialogContent>
    </Dialog>
  );
}

function DeleteDestination({
  destination,
  remove,
}: {
  destination: Destination;
  remove: ReturnType<typeof useDeleteDestination>;
}) {
  const [typed, setTyped] = useState("");
  return (
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        if (typed === destination.name) {
          remove.mutate();
        }
      }}
    >
      <DialogHeader>
        <DialogTitle>Delete {destination.name}?</DialogTitle>
        <DialogDescription>
          Its tables stop catching up, and Changeport forgets its key. The warehouse tables stay in{" "}
          {destination.database}.{destination.schema}, with their rows. Next, the console shows the
          SQL that removes its user and role from your account.
        </DialogDescription>
      </DialogHeader>
      <div className="flex flex-col gap-2">
        <Label htmlFor="confirm-destination">
          Type <span className="font-mono">{destination.name}</span> to confirm
        </Label>
        <Input
          id="confirm-destination"
          autoComplete="off"
          value={typed}
          onChange={(event) => {
            setTyped(event.target.value);
          }}
        />
      </div>
      {remove.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(remove.error)}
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
          variant="destructive"
          disabled={typed !== destination.name || remove.isPending}
        >
          {remove.isPending ? "Deleting" : "Delete destination"}
        </Button>
      </DialogFooter>
    </form>
  );
}
