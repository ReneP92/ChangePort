import type { Destination, TableDelivery } from "@/api/client";
import { formatAgo, formatDuration, formatSince } from "@/lib/format";
import type { Tone } from "@/lib/pipelines";

/** Whether a warehouse table has every change of its source, in words. */
export interface DeliveryText {
  text: string;
  /** What more helps to know: what comes next, since when, and what fails. */
  detail?: string;
  tone: Tone;
}

/** How each state is doing: changes that wait for the next catch-up are as they should be. */
export const deliveryTone: Record<TableDelivery["state"], Tone> = {
  Late: "behind",
  SourceBehind: "behind",
  Unknown: "idle",
  Starting: "idle",
  Waiting: "ok",
  UpToDate: "ok",
};

/**
 * Says whether a warehouse table has every change of its source. Counts are
 * of Kafka's messages, of which a deleted row is two, so more than one is
 * about as many.
 */
export function deliveryText(
  delivery: TableDelivery,
  unit: "change" | "message",
  now: number,
): DeliveryText {
  const { text, detail } = stateText(delivery, unit, now);
  const failing = delivery.failingSince
    ? `Catch-ups have failed for ${formatDuration(secondsSince(delivery.failingSince, now))}; the next one tries again`
    : undefined;
  const details = [detail, failing].filter((d) => d !== undefined).join(". ");
  return { text, tone: deliveryTone[delivery.state], ...(details ? { detail: details } : {}) };
}

function stateText(delivery: TableDelivery, unit: string, now: number): Omit<DeliveryText, "tone"> {
  const waiting = delivery.waiting ? countText(delivery.waiting, unit, "waiting") : undefined;
  switch (delivery.state) {
    case "Late":
      if (!delivery.caughtUpAt) {
        return {
          text: "Late: not caught up yet",
          ...(delivery.landingSince
            ? { detail: `Started landing ${formatAgo(delivery.landingSince, now)}` }
            : {}),
        };
      }
      return {
        text: waiting ? `Late: ${lowerFirst(waiting)}` : "Late",
        detail: `Last caught up ${formatAgo(delivery.caughtUpAt, now)}`,
      };
    case "SourceBehind":
      return {
        text: delivery.sourceBehindSince
          ? `Can't confirm: the source hasn't read its database since ${formatSince(delivery.sourceBehindSince, now)}`
          : "Can't confirm: the source hasn't read all of its database",
      };
    case "Unknown":
      return { text: "Can't tell right now: a measurement is missing" };
    case "Starting":
      return { text: "Not caught up yet" };
    case "Waiting":
      if (delivery.streaming && delivery.waiting) {
        return { text: `${countText(delivery.waiting, unit, "landing")}${oldestText(delivery)}` };
      }
      return {
        text: `${waiting ?? `Some ${unit}s waiting`}${oldestText(delivery)}`,
        ...(delivery.nextCatchUpAt ? { detail: nextText(delivery.nextCatchUpAt, now) } : {}),
      };
    case "UpToDate":
      return { text: "Up to date" };
  }
}

/** The state in a few words, for a column; the table's page says the rest. */
export function shortDeliveryText({ state, waiting, streaming }: TableDelivery): string {
  switch (state) {
    case "Late":
      return "Late";
    case "SourceBehind":
      return "Source not reading";
    case "Unknown":
      return "Can't tell right now";
    case "Starting":
      return "Not caught up yet";
    case "Waiting":
      if (!waiting) {
        return "Some waiting";
      }
      return `${waiting === 1 ? "1" : `About ${waiting.toLocaleString("en-US")}`} ${streaming ? "landing" : "waiting"}`;
    case "UpToDate":
      return "Up to date";
  }
}

/** The text within a sentence, such as "orders table to ORDERS, up to date". */
export const lowerFirst = (text: string) => text.charAt(0).toLowerCase() + text.slice(1);

const secondsSince = (at: string, now: number) => Math.max(0, (now - Date.parse(at)) / 1000);

const countText = (count: number, unit: string, doing: "waiting" | "landing") =>
  count === 1 ? `1 ${unit} ${doing}` : `About ${count.toLocaleString("en-US")} ${unit}s ${doing}`;

function oldestText({ oldestSeconds, oldestCapped }: TableDelivery): string {
  if (oldestSeconds === undefined) {
    return "";
  }
  return `, oldest ${oldestCapped ? "over " : ""}${formatDuration(oldestSeconds)}`;
}

function nextText(at: string, now: number): string {
  const seconds = (Date.parse(at) - now) / 1000;
  return seconds < 1 ? "Catching up now" : `Next catch-up in ${formatDuration(seconds)}`;
}

const urgency: Record<TableDelivery["state"], number> = {
  Late: 5,
  SourceBehind: 4,
  Unknown: 3,
  Waiting: 2,
  Starting: 1,
  UpToDate: 0,
};

/**
 * The delivery of the destination's table that needs a look most, and of
 * those alike the one that waits longest; undefined when none has one, as
 * for a paused destination.
 */
export function worstDelivery(destination: Destination): TableDelivery | undefined {
  return destination.tables
    .flatMap((t) => t.delivery ?? [])
    .toSorted(
      (a, b) =>
        urgency[b.state] - urgency[a.state] || (b.oldestSeconds ?? 0) - (a.oldestSeconds ?? 0),
    )[0];
}
