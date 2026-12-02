import type { Destination } from "@/api/client";
import { Badge } from "@/components/ui/badge";
import { settingUp } from "@/pages/destinations/progress";

/** A destination's phase, as a badge: Setting up, Merging, Paused, and so on. */
export function DestinationBadge({ destination }: { destination: Destination }) {
  if (destination.deleting) {
    return <Badge variant="destructive">Being deleted</Badge>;
  }
  switch (destination.phase) {
    case "Merging":
      return <Badge>Merging</Badge>;
    case "Loading":
      return <Badge>Loading first rows</Badge>;
    case "Stopped":
      return <Badge variant="outline">Paused</Badge>;
    case "Failed":
      return <Badge variant="destructive">Failed</Badge>;
  }
  switch (destination.reason) {
    case "NotChecked":
      return settingUp(destination) ? (
        <Badge variant="secondary">Setting up</Badge>
      ) : (
        <Badge variant="destructive">Checks failing</Badge>
      );
    case "WaitingForSource":
      return <Badge variant="secondary">Waiting for the source</Badge>;
    default:
      return <Badge variant="secondary">Starting</Badge>;
  }
}
