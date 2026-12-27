import { useRef, useState } from "react";
import { errorText, type Destination, type DestinationOptions } from "@/api/client";
import type { useChangeDestination } from "@/api/queries";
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  paceChange,
  paceChoices,
  paceValue,
  streaming,
  streamingKeepsNoVersions,
  type PaceChoice,
} from "@/pages/destinations/pace";

/**
 * How often a destination's tables catch up, which admins change here. It
 * asks before it switches to streaming, whose tables Snowflake keeps no
 * earlier versions of.
 */
export function PaceSetting({
  destination,
  options,
  change,
  admin,
  labelledBy,
}: {
  destination: Destination;
  options: DestinationOptions;
  change: ReturnType<typeof useChangeDestination>;
  admin: boolean;
  labelledBy: string;
}) {
  const [asking, setAsking] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);
  const choices = paceChoices(options, destination);
  const value = paceValue(destination);
  const chosen = choices.find((choice) => choice.value === value);
  if (!admin) {
    return value === streaming ? "As their changes arrive" : chosen?.label;
  }
  const toStreaming = choices.find((choice) => choice.value === streaming);
  return (
    <div className="flex flex-col gap-2">
      <Select
        value={value}
        disabled={change.isPending}
        onValueChange={(next) => {
          change.reset();
          if (next === streaming) {
            setAsking(true);
          } else {
            change.mutate(paceChange(next));
          }
        }}
      >
        <SelectTrigger ref={trigger} aria-labelledby={labelledBy} size="sm" className="w-48">
          <SelectValue />
        </SelectTrigger>
        <SelectContent
          onKeyDown={(event) => {
            // Choosing streaming opens the dialog at once, whose first button
            // the browser would click with the same press of Enter.
            if (event.key === "Enter") {
              event.preventDefault();
            }
          }}
        >
          {choices.map((choice) => (
            <SelectItem key={choice.value} value={choice.value}>
              {choice.label}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      {chosen?.cost && <span className="text-muted-foreground">{costText(chosen)}</span>}
      {change.error && !asking && (
        <span role="alert" className="text-destructive">
          {errorText(change.error)}
        </span>
      )}
      <Dialog
        open={asking}
        onOpenChange={(open) => {
          setAsking(open);
          if (!change.isPending) {
            change.reset();
          }
        }}
      >
        <DialogContent
          onCloseAutoFocus={(event) => {
            event.preventDefault();
            trigger.current?.focus();
          }}
        >
          <DialogHeader>
            <DialogTitle>Switch {destination.name} to streaming?</DialogTitle>
            <DialogDescription>
              Changes land as they arrive. {toStreaming && `${costText(toStreaming)}.`}
            </DialogDescription>
          </DialogHeader>
          <p className="text-sm">{streamingKeepsNoVersions}</p>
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
              type="button"
              disabled={change.isPending}
              onClick={() => {
                change.mutate(paceChange(streaming), {
                  onSuccess: () => {
                    setAsking(false);
                  },
                });
              }}
            >
              {change.isPending ? "Switching" : "Switch to streaming"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

const costText = ({ cost, costDepends }: PaceChoice) =>
  `${cost ?? ""} on an extra-small warehouse of its own${costDepends ? `, ${costDepends}` : ""}`;
