import { Fragment, type ReactNode } from "react";

/**
 * Text that may wrap only where at matches, such as after the dots of a
 * name, rather than inside its words. Chromium reads each break as a space,
 * so a link or label made of it names itself with aria-label.
 */
export function breakable(text: string, at: RegExp): ReactNode[] {
  return text.split(at).map((part, i) => (
    <Fragment key={i}>
      {i > 0 && <wbr />}
      {part}
    </Fragment>
  ));
}

/** Where names wrap: after the dots, underscores and hyphens of a topic, a group or a host. */
export const nameBreaks = /(?<=[._-])/;
