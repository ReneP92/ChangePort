import type { NumbersLeftOut as Column } from "@/api/client";
import { DocsLink } from "@/components/DocsLink";
import { Badge } from "@/components/ui/badge";
import { formatAgo } from "@/lib/format";
import { cn } from "@/lib/utils";

/**
 * A table's columns that had numbers Changeport cannot store, such as NaN,
 * each with whether its value or the whole row was left out.
 */
export function NumbersLeftOut({
  name,
  columns = [],
}: {
  /** The table's name, for people. */
  name: string;
  columns: Column[] | undefined;
}) {
  if (columns.length === 0) {
    return null;
  }
  const rows = columns.some((column) => column.lost === "Row");
  return (
    <section
      aria-label={`Numbers left out of ${name}`}
      className={cn(
        "flex flex-col gap-3 rounded-lg border p-3 sm:col-span-2",
        rows ? "border-destructive/40 bg-destructive/5" : "bg-muted/40",
      )}
    >
      <ul className="flex flex-col gap-2.5">
        {columns.map((column) => (
          <li
            key={column.column}
            className="grid items-start gap-1 sm:grid-cols-[5.5rem_minmax(0,1fr)] sm:gap-3"
          >
            <Badge variant={column.lost === "Row" ? "destructive" : "outline"} className="mt-0.5">
              {column.lost === "Row" ? "Row left out" : "Null"}
            </Badge>
            <span className="leading-snug [overflow-wrap:anywhere]">
              {column.lost === "Row" ? (
                <>
                  Key column <code>{column.column}</code> had NaN or an infinite number. Rows with
                  one are left out.
                </>
              ) : (
                <>
                  Column <code>{column.column}</code> had NaN or an infinite number, which arrived
                  as null.
                </>
              )}{" "}
              <time dateTime={column.lastAt} className="whitespace-nowrap text-muted-foreground">
                {formatAgo(column.lastAt)}
              </time>
            </span>
          </li>
        ))}
      </ul>
      <p className="leading-snug text-muted-foreground">
        Kafka&apos;s decimals can&apos;t hold these numbers. Everything else keeps syncing.{" "}
        <DocsLink
          page="postgres.html#numbers-that-cant-be-stored"
          className="text-foreground underline"
        >
          What to do
        </DocsLink>
      </p>
    </section>
  );
}
