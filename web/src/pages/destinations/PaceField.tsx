import type { DestinationOptions } from "@/api/client";
import { RadioGroup } from "@/components/ui/radio-group";
import { Choice } from "@/components/Wizard";
import { paceChoices, streaming, streamingKeepsNoVersions } from "@/pages/destinations/pace";

/** Asks how often a new destination's tables catch up, with what each choice costs. */
export function PaceField({
  options,
  value,
  onChange,
  problem,
}: {
  options: DestinationOptions;
  value: string;
  onChange: (value: string) => void;
  problem: string | null;
}) {
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className="mb-1 text-sm font-medium">How often tables catch up</legend>
      <p className="mb-2 text-sm text-muted-foreground">
        Snowflake bills at least a minute each time a catch-up resumes the warehouse. The credits
        are about what an extra-small warehouse of its own, suspended a minute after its last query,
        uses a month for a few tables.
      </p>
      <RadioGroup value={value} onValueChange={onChange} className="grid gap-3 sm:grid-cols-2">
        {paceChoices(options).map((choice) => (
          <Choice key={choice.value} name="pace" value={choice.value} title={choice.label}>
            {choice.costDepends
              ? `Changes land as they arrive. ${choice.cost ?? ""} ${choice.costDepends}.`
              : choice.cost}
          </Choice>
        ))}
      </RadioGroup>
      <div role="status" className="text-sm not-empty:mt-2">
        {value === streaming && streamingKeepsNoVersions}
      </div>
      {problem && <p className="text-sm text-destructive">{problem}</p>}
    </fieldset>
  );
}
