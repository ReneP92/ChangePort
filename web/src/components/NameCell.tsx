import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

/**
 * A table cell whose long names, such as a source's topics or a database's
 * host, wrap rather than widen the table until its numbers scroll out of
 * view; the table scrolls sideways only once the cell is this narrow.
 * Tables that use it are whitespace-nowrap, which this cell undoes. Plain
 * text made with breakable names the cell with label, as Chromium reads
 * each break as a space; a link names itself.
 */
export function NameCell({
  className,
  label,
  children,
}: {
  className?: string;
  label?: string | undefined;
  children: ReactNode;
}) {
  return (
    <td className={cn("py-2 whitespace-normal", className)} aria-label={label}>
      <div className="min-w-40 [overflow-wrap:anywhere]">{children}</div>
    </td>
  );
}
