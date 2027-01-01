import { describe, expect, test } from "bun:test";
import type { Destination, DestinationTableStatus, TableDelivery } from "@/api/client";
import { deliveryText, shortDeliveryText, worstDelivery } from "@/lib/delivery";
import { formatTime } from "@/lib/format";

const now = new Date(2026, 11, 25, 12, 0, 0).getTime();
const at = (minutes: number) => new Date(now + minutes * 60_000).toISOString();

describe("deliveryText", () => {
  const cases: [string, TableDelivery, ReturnType<typeof deliveryText>][] = [
    ["everything landed", { state: "UpToDate", waiting: 0 }, { text: "Up to date", tone: "ok" }],
    [
      "changes wait",
      { state: "Waiting", waiting: 240, oldestSeconds: 240, nextCatchUpAt: at(6) },
      {
        text: "About 240 changes waiting, oldest 4 minutes",
        detail: "Next catch-up in 6 minutes",
        tone: "ok",
      },
    ],
    [
      "one waits while the table catches up",
      { state: "Waiting", waiting: 1, oldestSeconds: 240, nextCatchUpAt: at(-1) },
      { text: "1 change waiting, oldest 4 minutes", detail: "Catching up now", tone: "ok" },
    ],
    [
      "the oldest waits longer than Changeport looks",
      { state: "Waiting", waiting: 240, oldestSeconds: 23 * 3600, oldestCapped: true },
      { text: "About 240 changes waiting, oldest over 23 hours", tone: "ok" },
    ],
    [
      "changes land as they arrive",
      { state: "Waiting", streaming: true, waiting: 240, oldestSeconds: 8 },
      { text: "About 240 changes landing, oldest 8 seconds", tone: "ok" },
    ],
    [
      "one change lands as it arrives",
      { state: "Waiting", streaming: true, waiting: 1, oldestSeconds: 2 },
      { text: "1 change landing, oldest 2 seconds", tone: "ok" },
    ],
    [
      "late while streaming",
      {
        state: "Late",
        streaming: true,
        waiting: 1900,
        oldestSeconds: 180,
        caughtUpAt: at(-3),
        failingSince: at(-2),
      },
      {
        text: "Late: about 1,900 changes waiting",
        detail:
          "Last caught up 3 minutes ago. Catch-ups have failed for 2 minutes; the next one tries again",
        tone: "behind",
      },
    ],
    [
      "late",
      { state: "Late", waiting: 1900, oldestSeconds: 3000, caughtUpAt: at(-52) },
      {
        text: "Late: about 1,900 changes waiting",
        detail: "Last caught up 52 minutes ago",
        tone: "behind",
      },
    ],
    [
      "late before it ever caught up",
      { state: "Late", landingSince: at(-120) },
      {
        text: "Late: not caught up yet",
        detail: "Started landing 2 hours ago",
        tone: "behind",
      },
    ],
    [
      "late, without a count",
      { state: "Late", caughtUpAt: at(-52) },
      { text: "Late", detail: "Last caught up 52 minutes ago", tone: "behind" },
    ],
    [
      "the source stopped reading today",
      { state: "SourceBehind", waiting: 0, sourceBehindSince: at(-78) },
      {
        text: `Can't confirm: the source hasn't read its database since ${formatTime(at(-78))}`,
        tone: "behind",
      },
    ],
    [
      "the source stopped reading on another day",
      { state: "SourceBehind", sourceBehindSince: at(-24 * 60) },
      {
        text: `Can't confirm: the source hasn't read its database since ${new Date(now - 24 * 3600_000).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" })}`,
        tone: "behind",
      },
    ],
    [
      "not measured",
      { state: "Unknown", caughtUpAt: at(-5) },
      { text: "Can't tell right now: a measurement is missing", tone: "idle" },
    ],
    ["starting", { state: "Starting" }, { text: "Not caught up yet", tone: "idle" }],
    [
      "nothing waits, and catch-ups fail",
      { state: "UpToDate", failingSince: at(-12) },
      {
        text: "Up to date",
        detail: "Catch-ups have failed for 12 minutes; the next one tries again",
        tone: "ok",
      },
    ],
    [
      "late, and catch-ups fail",
      { state: "Late", caughtUpAt: at(-52), failingSince: at(-12) },
      {
        text: "Late",
        detail:
          "Last caught up 52 minutes ago. Catch-ups have failed for 12 minutes; the next one tries again",
        tone: "behind",
      },
    ],
  ];
  for (const [name, delivery, want] of cases) {
    test(name, () => {
      expect(deliveryText(delivery, "change", now)).toEqual(want);
    });
  }

  test("counts a custom source's messages", () => {
    const { text } = deliveryText({ state: "Waiting", waiting: 2 }, "message", now);
    expect(text).toBe("About 2 messages waiting");
  });
});

test("shortDeliveryText fits a column of the destinations", () => {
  const short = (d: TableDelivery) => shortDeliveryText(d);
  expect(short({ state: "Late", waiting: 1900 })).toBe("Late");
  expect(short({ state: "SourceBehind", sourceBehindSince: at(-4) })).toBe("Source not reading");
  expect(short({ state: "Unknown" })).toBe("Can't tell right now");
  expect(short({ state: "Waiting" })).toBe("Some waiting");
  expect(short({ state: "Waiting", waiting: 1 })).toBe("1 waiting");
  expect(short({ state: "Waiting", waiting: 1900 })).toBe("About 1,900 waiting");
  expect(short({ state: "Waiting", streaming: true, waiting: 240 })).toBe("About 240 landing");
  expect(short({ state: "Waiting", streaming: true, waiting: 1 })).toBe("1 landing");
  expect(short({ state: "Starting" })).toBe("Not caught up yet");
  expect(short({ state: "UpToDate", waiting: 0 })).toBe("Up to date");
});

describe("worstDelivery", () => {
  const table = (delivery?: TableDelivery): DestinationTableStatus => ({
    schema: "public",
    name: "orders",
    state: delivery ? "Merging" : "Stopped",
    rowsMerged: 1,
    resyncable: true,
    checkable: true,
    skippable: false,
    ...(delivery ? { delivery } : {}),
  });
  const worst = (...tables: DestinationTableStatus[]) =>
    worstDelivery({ tables } as unknown as Destination);

  test("is the state that needs a look most, of the tables with one", () => {
    const states = ["Late", "SourceBehind", "Unknown", "Waiting", "Starting", "UpToDate"] as const;
    states.forEach((state, i) => {
      const rest = states.slice(i).map((s) => table({ state: s }));
      expect(worst(table(), ...rest.reverse())?.state).toBe(state);
    });
    expect(worst(table())).toBeUndefined();
  });

  test("of tables that wait alike is the one that waits longest", () => {
    const waits = (oldestSeconds: number) => table({ state: "Waiting", waiting: 5, oldestSeconds });
    expect(worst(waits(30), waits(600), waits(60))?.oldestSeconds).toBe(600);
  });
});
