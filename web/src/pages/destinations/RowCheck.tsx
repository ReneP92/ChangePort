import { ChevronRight, EllipsisIcon } from "lucide-react";
import { useId } from "react";
import { errorText, type DestinationTableStatus, type TableRowCheck } from "@/api/client";
import { useCheckTableRows } from "@/api/queries";
import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { formatDate, formatDayTime, rangeText } from "@/lib/rowcheck";
import { tableName } from "@/lib/tables";

const count = (n: number | undefined) => (n ?? 0).toLocaleString("en-US");

/** What an admin can do with a table: have its rows counted now, and resync it. */
export function TableActions({
  destination,
  table,
  onResync,
  onError,
}: {
  destination: string;
  table: DestinationTableStatus;
  onResync: (() => void) | undefined;
  /** Takes why the rows are not counted now, or nothing once they are. */
  onError: (message: string | undefined) => void;
}) {
  const check = useCheckTableRows(destination);
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          className="size-7 self-center"
          aria-label={`Actions for ${tableName(table)}`}
        >
          <EllipsisIcon />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-auto">
        {table.checkable && (
          <DropdownMenuItem
            disabled={check.isPending || table.rowCheck?.running === "Requested"}
            onSelect={() => {
              onError(undefined);
              check.mutate(
                { schema: table.schema, name: table.name },
                {
                  onError: (error) => {
                    onError(errorText(error));
                  },
                },
              );
            }}
          >
            Check row counts now
          </DropdownMenuItem>
        )}
        {onResync && <DropdownMenuItem onSelect={onResync}>Resync table…</DropdownMenuItem>}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/**
 * What differs between a table's rows in Postgres and Snowflake: both
 * counts, the keys they are in, the copy the sink saved before it said so,
 * and for admins the resync that puts the table right.
 */
export function RowDifference({
  check,
  table,
  now,
  onResync,
}: {
  check: TableRowCheck;
  table: DestinationTableStatus;
  now: number;
  onResync: (() => void) | undefined;
}) {
  const rangesTitle = useId();
  const resyncing = table.resync?.state === "Requested" || table.resync?.state === "Copying";
  const known = check.knownRows ?? 0;
  return (
    <Collapsible className="flex flex-col items-start gap-2 rounded-md border border-destructive/30 bg-destructive/5 p-3">
      <p className="leading-snug text-muted-foreground">
        Changeport counted twice, and told its operators when it told you. A resync replaces the
        warehouse table&apos;s rows with what Postgres has.
      </p>
      <div className="flex flex-wrap gap-2">
        {onResync && !resyncing && (
          <Button size="sm" onClick={onResync}>
            Resync table
          </Button>
        )}
        <CollapsibleTrigger asChild>
          <Button size="sm" variant="outline" className="group/details">
            What differs
            <ChevronRight className="transition-transform group-data-[state=open]/details:rotate-90 motion-reduce:transition-none" />
          </Button>
        </CollapsibleTrigger>
      </div>
      <CollapsibleContent className="flex w-full min-w-0 flex-col gap-3 pt-1">
        <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 tabular-nums">
          <dt className="text-muted-foreground">In Postgres</dt>
          <dd>{count(check.postgresRows)} rows</dd>
          <dt className="text-muted-foreground">In Snowflake</dt>
          <dd>{count(check.snowflakeRows)} rows, without those marked deleted</dd>
          {known !== 0 && (
            <>
              <dt className="text-muted-foreground">Expected</dt>
              <dd>
                {count(Math.abs(known))} {known < 0 ? "fewer" : "more"} in Snowflake, since the
                table&apos;s partitions changed
              </dd>
            </>
          )}
          {check.checkedAt && (
            <>
              <dt className="text-muted-foreground">Counted</dt>
              <dd>{formatDayTime(check.checkedAt, now)}</dd>
            </>
          )}
          {check.matchedAt && (
            <>
              <dt className="text-muted-foreground">Last matched</dt>
              <dd>{formatDayTime(check.matchedAt, now)}</dd>
            </>
          )}
        </dl>
        {check.ranges && check.ranges.length > 0 ? (
          <div className="flex flex-col gap-1">
            <p id={rangesTitle} className="text-muted-foreground">
              Where the counts differ, by primary key
            </p>
            {/* A range of UUIDs is too wide for a table's column on a phone. */}
            <ul aria-labelledby={rangesTitle} className="max-w-3xl divide-y tabular-nums">
              {check.ranges.map((range) => (
                <li
                  key={rangeText(range)}
                  className="flex flex-wrap justify-between gap-x-6 py-1 leading-snug"
                >
                  <span className="min-w-0 [overflow-wrap:anywhere]">{rangeText(range)}</span>
                  <span className="text-muted-foreground">
                    {count(range.postgresRows)} in Postgres, {count(range.snowflakeRows)} in
                    Snowflake
                  </span>
                </li>
              ))}
            </ul>
          </div>
        ) : (
          <p className="leading-snug text-muted-foreground">
            Changeport can&apos;t say where: it counts ranges only of keys that are a number, a UUID
            or a date.
          </p>
        )}
        <p className="leading-snug text-muted-foreground">
          {check.savedTable ? (
            <>
              A copy of the warehouse table from when the counts first differed is{" "}
              <code className="[overflow-wrap:anywhere] text-foreground">{check.savedTable}</code>,
              in the same schema. It stays{" "}
              {check.savedUntil ? `until ${formatDate(check.savedUntil, now)}` : "for 14 days"},
              also after a resync. Snowflake bills its storage only for what the table has changed
              since.
            </>
          ) : (
            "There is no copy of the warehouse table from when the counts first differed: it could not be saved, or its 14 days are over."
          )}
        </p>
      </CollapsibleContent>
    </Collapsible>
  );
}
