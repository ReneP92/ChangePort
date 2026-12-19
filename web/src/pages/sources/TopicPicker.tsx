import { useId, useState, type ReactNode } from "react";
import type { Topic } from "@/api/client";
import { Badge } from "@/components/ui/badge";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { unpickableTopic } from "@/lib/customSources";
import { cn } from "@/lib/utils";

/** Shows a filter once there are more topics than fit at a glance. */
const filterFrom = 8;

/** A topic created from the picker: its name, and how it keeps old messages. */
export interface CreatedTopic {
  name: string;
  cleanupPolicy: string;
}

/** A topic chosen before the list of topics has it, as one just created. */
function placeholder(name: string): Topic {
  return {
    name,
    partitions: 0,
    replicationFactor: 0,
    tiered: false,
    cleanupPolicy: "delete",
    sources: [],
  };
}

/**
 * The topics a custom source may write, to choose from, with the caller's
 * button that creates one, which is then chosen. The topics it writes already show checked, as
 * the source may leave them; others that cannot join show disabled, with
 * the reason.
 */
export function TopicPicker({
  topics,
  selected,
  onChange,
  max,
  source,
  createTopic,
}: {
  topics: Topic[];
  selected: string[];
  onChange: (selected: string[]) => void;
  max: number;
  /** The source the topics are for, whose topics it writes already. */
  source?: string;
  /** A button that creates a topic and tells onCreated of it. */
  createTopic?: ((onCreated: (topic: CreatedTopic) => void) => ReactNode) | undefined;
}) {
  const id = useId();
  const [filter, setFilter] = useState("");
  const chosen = new Set(selected);
  // A topic just created may not be listed yet.
  const listed: Topic[] = [
    ...topics,
    ...selected.filter((name) => !topics.some((topic) => topic.name === name)).map(placeholder),
  ];
  const shown = listed.filter((topic) =>
    topic.name.toLowerCase().includes(filter.trim().toLowerCase()),
  );
  const full = chosen.size >= max;
  const toggle = (name: string, on: boolean) => {
    onChange(on ? [...selected, name] : selected.filter((topic) => topic !== name));
  };
  return (
    <div className="flex flex-col gap-3 text-sm">
      <div className="flex flex-wrap items-end justify-between gap-3">
        {listed.length >= filterFrom ? (
          <div className="flex min-w-48 flex-1 flex-col gap-2">
            <Label htmlFor={`${id}-filter`}>Filter topics</Label>
            <Input
              id={`${id}-filter`}
              type="search"
              autoComplete="off"
              placeholder="orders"
              value={filter}
              onChange={(event) => {
                setFilter(event.target.value);
              }}
              onKeyDown={(event) => {
                // Enter filters, rather than sending the form the picker is in.
                if (event.key === "Enter") {
                  event.preventDefault();
                }
              }}
            />
          </div>
        ) : (
          <span />
        )}
        {createTopic?.((created) => {
          // A topic the source could not write, such as a compacted one,
          // shows with the reason rather than chosen.
          const topic = { ...placeholder(created.name), cleanupPolicy: created.cleanupPolicy };
          if (!full && unpickableTopic(topic) === null) {
            onChange([...selected, created.name]);
          }
        })}
      </div>
      <ul aria-label="Topics" className="flex flex-col divide-y rounded-lg border">
        {shown.map((topic) => {
          // Element IDs by position: topic names hold characters IDs should not.
          const checkbox = `${id}-topic-${String(listed.indexOf(topic))}`;
          const checked = chosen.has(topic.name);
          const problem = checked ? null : unpickableTopic(topic);
          const disabled = problem !== null || (!checked && full);
          const others = topic.sources.filter(
            (other) => other.kind === "custom" && other.name !== source,
          );
          return (
            <li key={topic.name} className="flex items-start gap-3 px-3 py-2.5">
              <Checkbox
                id={checkbox}
                className="mt-0.5"
                checked={checked}
                disabled={disabled}
                onCheckedChange={(value) => {
                  toggle(topic.name, value === true);
                }}
              />
              <Label
                htmlFor={checkbox}
                className={cn(
                  "flex min-w-0 flex-1 flex-col items-start gap-1 font-normal",
                  disabled && "cursor-not-allowed",
                )}
              >
                <span className="flex flex-wrap items-center gap-2">
                  <span
                    className={cn(
                      "font-medium [overflow-wrap:anywhere]",
                      problem !== null && "text-muted-foreground",
                    )}
                  >
                    {topic.name}
                  </span>
                  {topic.sources.some((s) => s.name === source) && (
                    <Badge variant="secondary">Written</Badge>
                  )}
                </span>
                {problem !== null && (
                  <span className="leading-snug text-muted-foreground">{problem}</span>
                )}
                {problem === null && others.length > 0 && (
                  <span className="leading-snug [overflow-wrap:anywhere] text-muted-foreground">
                    Also written by {others.map((other) => other.name).join(", ")}
                  </span>
                )}
              </Label>
            </li>
          );
        })}
        {shown.length === 0 && (
          <li className="px-3 py-2.5 text-muted-foreground">
            {listed.length === 0
              ? "There are no topics yet. Create one."
              : "No topic matches the filter."}
          </li>
        )}
      </ul>
      <p className="text-muted-foreground" role="status">
        {chosen.size === 0
          ? "No topic chosen yet."
          : `${String(chosen.size)} topic${chosen.size === 1 ? "" : "s"} chosen.`}
        {full && ` A source writes at most ${String(max)} topics.`}
      </p>
    </div>
  );
}
