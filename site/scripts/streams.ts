/**
 * Draws the hero's map of a customer's streams (docs/site.md): three
 * sources send their changes into Changeport, which routes each change only
 * to the apps that subscribe to its source, and loads Postgres: shop into
 * Snowflake: analytics. The cards Changeport watches, the Postgres source
 * it reads, the Snowflake destination it loads and every app, say how far
 * behind they are, and a queue of the changes waiting there builds up on
 * their wire; past the threshold, the card turns into an alert. src/main.ts
 * plays the story, and src/model.ts says what the model is: its sources,
 * apps and subscriptions, and each card's level at each second.
 *
 * The map is laid out in em, off a font size that follows its width
 * (style.css), so that it scales as one drawing. The pages plugin in
 * vite.config.ts puts it where index.html says <!-- include:streams -->,
 * and the latest change under it where it says <!-- include:latest -->.
 */

import {
  type App,
  colors,
  kinds,
  lags,
  levels,
  names,
  type Source,
  start,
  states,
  subscriptions,
  waiting,
  watched,
} from "../src/model.ts";
import { logo } from "./logos.ts";

const numbers = new Intl.NumberFormat("en-US");

const ICONS = {
  cart: "M3 4h2l2.2 10.4a1 1 0 0 0 1 .8h8.6a1 1 0 0 0 1-.8L19.5 8H6M9 20h.01M17 20h.01",
  card: "M3 6h18v12H3zM3 10h18M7 15h4",
  receipt: "M6 3h12v18l-3-2-3 2-3-2-3 2zM9 8h6M9 12h6M9 16h3",
  shield: "M12 3l8 3v6c0 4.5-3.4 8-8 9-4.6-1-8-4.5-8-9V6zM9 12l2 2 4-4",
  search: "M11 18a7 7 0 1 0 0-14 7 7 0 0 0 0 14zM20 20l-4-4",
  check: "M5 12.5l4.5 4.5L19 7.5",
  clock: "M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM12 7v5l3 2",
  alert: "M12 7v6M12 17h.01",
};

const icon = (name: keyof typeof ICONS, extra = "") =>
  `<svg viewBox="0 0 24 24"${extra} aria-hidden="true"><path d="${ICONS[name]}" /></svg>`;

const tile = (svg: string, mark = false) =>
  `<span class="flow-tile${mark ? " is-mark" : ""}">${svg}</span>`;

/** What each card shows on its tile: its product's mark, or an icon. */
const tiles: Record<Source | App, string> = {
  pg: tile(logo("postgres"), true),
  checkout: tile(icon("cart")),
  payments: tile(icon("card")),
  billing: tile(icon("receipt")),
  fraud: tile(icon("shield")),
  search: tile(icon("search")),
  warehouse: tile(logo("snowflake"), true),
};

const state = (level: number) =>
  Object.entries(states(level))
    .filter(([, on]) => on)
    .map(([name]) => ` ${name}`)
    .join("");

/** What a watched card says while behind: the changes waiting, and for whom. */
const detail = (id: Source | App, level: number) =>
  `<span data-waiting="${id}">${numbers.format(waiting(level))}</span> ` +
  (id in colors
    ? "changes wait in its log for Changeport to read them."
    : "changes wait for it to read them.");

/** A source's or an app's card: its icon, its name, what it sends or how far behind it is. */
function card(id: Source | App) {
  const source = id in colors;
  const level = start[id];
  const watching = watched.includes(id);
  const tint = source ? ` style="--c:${colors[id as Source]}"` : "";
  const status = watching
    ? `<span class="flow-status">${icon("check", ' class="flow-ok"')}${icon("clock", ' class="flow-clock"')}${icon("alert", ' class="flow-alarm"')}` +
      `<span data-behind="${id}">${lags[level]}</span></span>`
    : "";
  return (
    `<div class="flow-card${source ? " is-source" : ""}${state(level)}" data-chip="${id}"${tint}>` +
    tiles[id] +
    `<span class="flow-text"><span class="flow-name">${names[id]}</span>` +
    (source ? `<span class="flow-kind">${kinds[id as Source]}</span>` : "") +
    status +
    `</span>` +
    (watching ? `<span class="flow-detail"><span>${detail(id, level)}</span></span>` : "") +
    `</div>`
  );
}

/**
 * A wire into or out of Changeport, with the changes moving along it in
 * the colors of their sources, one after another, and the queue of the
 * changes waiting at its card when watched: by the source, which waits to
 * be read, or by the app, which reads too slowly.
 */
function wire(id: Source | App, from: Source[]) {
  const level = start[id];
  const dots = from
    .map(
      (source, i) =>
        `<line class="flow-dots" data-from="${source}" x1="0" y1="50%" x2="100%" y2="50%" style="--c:${colors[source]};--i:${i}" />`,
    )
    .join("");
  const queue = watched.includes(id)
    ? `<span class="flow-queue${state(level)}" data-queue="${id}">` +
      Array.from(
        { length: levels },
        (_, i) => `<i class="level${i < level ? " on" : ""}"></i>`,
      ).join("") +
      `</span>`
    : "";
  return (
    `<span class="flow-wire${id in colors ? " is-in" : " is-out"}${state(level)}" data-wire="${id}" style="--n:${from.length}">` +
    `<svg aria-hidden="true"><line class="flow-base" x1="0" y1="50%" x2="100%" y2="50%" />${dots}</svg>${queue}</span>`
  );
}

/**
 * What Changeport's log shows passing through: each source's kind of
 * change, and where. One pass of it is taller than the log can ever be, so
 * that the log never runs out of rows as it scrolls.
 */
const log: [Source, string, string][] = [
  ["pg", "UPD", "orders"],
  ["checkout", "EVT", "checkout"],
  ["payments", "EVT", "payment"],
  ["pg", "INS", "orders"],
  ["checkout", "EVT", "cart"],
  ["pg", "UPD", "orders"],
  ["payments", "EVT", "refund"],
  ["pg", "DEL", "orders"],
  ["checkout", "EVT", "checkout"],
  ["payments", "EVT", "payment"],
  ["pg", "UPD", "orders"],
  ["checkout", "EVT", "cart"],
  ["pg", "INS", "orders"],
  ["payments", "EVT", "payout"],
  ["checkout", "EVT", "checkout"],
  ["pg", "UPD", "orders"],
  ["payments", "EVT", "payment"],
  ["checkout", "EVT", "coupon"],
];

/** Changeport: its name, and its log of the changes it routes, scrolling. */
function changeport() {
  // The rows twice, so that the log scrolls on without a seam.
  const rows = [...log, ...log]
    .map(([source, op, table]) => `<li><b style="--c:${colors[source]}">${op}</b> ${table}</li>`)
    .join("");
  return (
    `<div class="flow-hub island" data-theme="light">` +
    `<span class="flow-hub-name"><svg viewBox="0 0 32 32" aria-hidden="true">` +
    `<rect x="7" y="8" width="13" height="3.6" rx="1.8" fill="white" />` +
    `<rect x="7" y="14.2" width="8.5" height="3.6" rx="1.8" fill="white" />` +
    `<circle cx="20.5" cy="16" r="2.1" fill="#2dd4bf" />` +
    `<rect x="7" y="20.4" width="19" height="3.6" rx="1.8" fill="white" /></svg>Changeport</span>` +
    `<span class="flow-hub-label">Change log</span>` +
    `<div class="flow-log"><ul class="flow-log-rows">${rows}</ul></div>` +
    `</div>`
  );
}

const sources = Object.keys(colors) as Source[];
const apps = Object.keys(subscriptions) as App[];

/** The map: sources, Changeport and apps, as one picture with a description. */
export function renderStreams(): string {
  const title =
    "Postgres: shop, checkout-api and payments-api send their changes into Changeport, which delivers each change only to the apps subscribed to its source: billing, fraud-checks and search-indexer, and loads Postgres: shop into Snowflake: analytics. Postgres: shop and each app say how far behind they are, and past a few minutes Changeport raises an alert. Here search-indexer, then Postgres: shop, falls behind and catches up; In plain words says which, right now.";
  return `<div class="flow-frame hidden sm:block">
<div class="flow-map" role="img" aria-label="${title}">
<div class="flow-side">
${sources.map((s) => `<div class="flow-lane">${card(s)}${wire(s, [s])}</div>`).join("\n")}
</div>
${changeport()}
<div class="flow-side">
${apps.map((a) => `<div class="flow-lane">${wire(a, subscriptions[a])}${card(a)}</div>`).join("\n")}
</div>
</div>
</div>`;
}

/** The latest changes the hero shows under its streams, in turn (main.ts). */
const latest: [Source, string][] = [
  ["pg", "Order #48213 went from pending to paid"],
  ["checkout", "A cart of 3 items was checked out"],
  ["payments", "A payment of $84.20 was captured"],
  ["pg", "Order #48214 was placed"],
];

/**
 * The latest change, in plain words, with the source it came from. All of
 * them share one place, so that it keeps the height of the tallest.
 */
export function renderLatest(): string {
  return latest
    .map(
      ([source, text], i) =>
        `<span data-latest class="flow-latest${i ? " invisible" : ""}"><span class="flow-latest-dot" style="--c:${colors[source]}"></span>` +
        `<span><b>${names[source]}</b> <span aria-hidden="true">&middot;</span> ${text}</span></span>`,
    )
    .join("");
}
