/**
 * The hero's model of a customer's streams, as both scripts/streams.ts,
 * which draws it, and main.ts, which plays its story, know it.
 */

export type Source = "pg" | "checkout" | "payments";
export type App = "billing" | "fraud" | "search" | "warehouse";

export const names: Record<Source | App, string> = {
  pg: "Postgres: shop",
  checkout: "checkout-api",
  payments: "payments-api",
  billing: "billing",
  fraud: "fraud-checks",
  search: "search-indexer",
  warehouse: "Snowflake: analytics",
};

/** Each source's color, which its changes, labels and topics show. */
export const colors: Record<Source, string> = {
  pg: "#2f9e8f",
  checkout: "#3b6fd8",
  payments: "#9457e0",
};

/** The topic each source's changes go to. */
export const topics: Record<Source, string> = {
  pg: "shop.public.orders",
  checkout: "orders",
  payments: "payments",
};

/** What each source sends. */
export const kinds: Record<Source, string> = {
  pg: "Row changes",
  checkout: "Events",
  payments: "Events",
};

/** The sources each app subscribes to. */
export const subscriptions: Record<App, Source[]> = {
  billing: ["pg", "payments"],
  fraud: ["checkout", "payments"],
  search: ["checkout"],
  // A Snowflake destination loads a Postgres source's tables.
  warehouse: ["pg"],
};

/**
 * What Changeport watches for changes waiting: the Postgres source it
 * reads, the Snowflake destination it loads, and every app. checkout-api
 * and payments-api write to Kafka themselves, so what waits in them is
 * theirs to see.
 */
export const watched: (Source | App)[] = ["pg", "billing", "fraud", "search", "warehouse"];

/**
 * The changes a watched card's queue holds at most, the level past which
 * its card stops saying it is up to date, the level past which Changeport
 * alerts, and far behind.
 */
export const levels = 8;
export const late = 2;
export const threshold = 4;
export const severe = 7;

/** How far behind a watched card is at each level, as it says. */
export const lags = [
  "Up to date",
  "Up to date",
  "Up to date",
  "40 s behind",
  "1 min behind",
  "2 min behind",
  "4 min behind",
  "6 min behind",
  "9 min behind",
];

export const isBehind = (level: number) => level > threshold;
export const isSevere = (level: number) => level >= severe;

/** The classes of a watched card, its wire and its queue at a level. */
export const states = (level: number) => ({
  "is-late": level > late,
  "is-behind": isBehind(level),
  "is-severe": isSevere(level),
});

/** The changes waiting at a card at a level. */
export const waiting = (level: number) => level * 155;

// Up by one a second from a time to a peak, held until a later time, then
// down by three a second.
const ramp = (t: number, from: number, to: number, peak: number) =>
  t < from ? 0 : t < to ? Math.min(peak, 1 + t - from) : Math.max(0, peak - 3 * (t - to + 1));

/**
 * The level of each watched card at a second of the hero's story, which
 * main.ts plays over 32 seconds: search-indexer falls behind and catches
 * up, then Postgres: shop does. While a card keeps up, a change or two
 * waits there now and then.
 */
export function levelsAt(second: number): Record<Source | App, number> {
  const t = second % 32;
  const level = Object.fromEntries(
    (Object.keys(names) as (Source | App)[]).map((id) => {
      const i = watched.indexOf(id);
      return [id, i < 0 ? 0 : (second * 7 + i * 3) % 5 === 0 ? 2 : (second + i) % 3 === 0 ? 1 : 0];
    }),
  ) as Record<Source | App, number>;
  level.search = Math.max(level.search, ramp(t, 3, 14, levels));
  level.pg = Math.max(level.pg, ramp(t, 18, 28, 7));
  return level;
}

/**
 * The second of the story the page starts at, and each card's level then:
 * search-indexer behind, as without the script or with reduced motion.
 */
export const opening = 8;
export const start = levelsAt(opening);
