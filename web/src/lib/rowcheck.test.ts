import { describe, expect, test } from "bun:test";
import type { TableRowCheck } from "@/api/client";
import { formatTime } from "@/lib/format";
import { formatDate, rangeText, rowCheckText } from "@/lib/rowcheck";

const now = new Date(2027, 0, 5, 12, 0, 0).getTime();
const at = (month: number, day: number, hour = 3, minute = 10) =>
  new Date(month === 11 ? 2026 : 2027, month, day, hour, minute).toISOString();
const time = formatTime(at(0, 5));

describe("rowCheckText", () => {
  const match: TableRowCheck = {
    result: "Match",
    postgresRows: 1_204_311,
    snowflakeRows: 1_204_311,
    checkedAt: at(0, 5),
    matchedAt: at(0, 5),
  };
  const differs: TableRowCheck = {
    ...match,
    result: "Differs",
    snowflakeRows: 1_204_241,
    differenceRows: -70,
    matchedAt: at(0, 3),
  };
  const known: TableRowCheck = {
    ...match,
    result: "Known",
    snowflakeRows: 1_514_311,
    knownRows: 310_000,
    knownSince: at(0, 3),
  };
  const matched = { text: `1,204,311 rows in both · checked today at ${time}`, tone: "ok" };
  const missing = {
    text: `70 rows missing in Snowflake · checked today at ${time}`,
    tone: "problem",
  };
  const cases: [string, TableRowCheck | undefined, object][] = [
    ["nothing known", undefined, { text: "Not checked yet", tone: "note" }],
    ["no check yet", {}, { text: "Not checked yet", tone: "note" }],
    ["a match", match, matched],
    [
      "one row, yesterday",
      { ...match, postgresRows: 1, checkedAt: at(0, 4, 23, 59) },
      { text: `1 row in both · checked yesterday at ${formatTime(at(0, 4, 23, 59))}`, tone: "ok" },
    ],
    [
      "an empty table, last year",
      { ...match, postgresRows: 0, checkedAt: at(11, 28) },
      { text: `0 rows in both · checked on ${formatDate(at(11, 28), now)} at ${time}`, tone: "ok" },
    ],
    ["missing rows", differs, missing],
    [
      "one missing row",
      { ...differs, differenceRows: -1 },
      { text: `1 row missing in Snowflake · checked today at ${time}`, tone: "problem" },
    ],
    [
      "extra rows",
      { ...differs, differenceRows: 12 },
      { text: `12 rows too many in Snowflake · checked today at ${time}`, tone: "problem" },
    ],
    [
      "a known difference",
      known,
      {
        text: `1,204,311 rows, and 310,000 more in Snowflake since the table's partitions changed, noticed on ${formatDate(at(0, 3), now)} · checked today at ${time}`,
        tone: "note",
      },
    ],
    [
      "one row fewer, known",
      { ...known, postgresRows: 1, knownRows: -1, knownSince: at(0, 5) },
      {
        text: `1 row, and 1 fewer in Snowflake since the table's partitions changed, noticed today · checked today at ${time}`,
        tone: "note",
      },
    ],
    [
      "asked for",
      { running: "Requested" },
      { text: "Check requested, waiting to start", tone: "running" },
    ],
    [
      "the first check",
      { running: "Counting", percent: 40 },
      { text: "Counting rows, about 40%", tone: "running" },
    ],
    ["a check just begun", { running: "Counting" }, { text: "Counting rows", tone: "running" }],
    [
      "waiting for Snowflake",
      { running: "Landing" },
      { text: "Counted in Postgres, waiting for the next catch-up", tone: "running" },
    ],
    [
      "being confirmed",
      { running: "Confirming" },
      { text: "Row counts differ, counting again to be sure", tone: "running" },
    ],
    [
      "a check after a match",
      { ...match, running: "Counting", percent: 40, notChecked: "The last one failed." },
      { ...matched, detail: "Counting rows, about 40%" },
    ],
    [
      "a check after a difference",
      { ...differs, running: "Landing" },
      { ...missing, detail: "Counted in Postgres, waiting for the next catch-up" },
    ],
    [
      "not checked",
      { ...match, matchedAt: at(0, 2), notChecked: "A policy hides rows from Changeport's role." },
      {
        text: `Not checked · last matched on ${formatDate(at(0, 2), now)}`,
        detail: "A policy hides rows from Changeport's role.",
        tone: "note",
      },
    ],
    [
      "never checked, and why",
      { notChecked: "The source is paused." },
      { text: "Not checked", detail: "The source is paused.", tone: "note" },
    ],
    [
      "a difference, not checked since",
      { ...differs, notChecked: "The source is paused." },
      { ...missing, detail: "Not checked since: The source is paused." },
    ],
    [
      "a match after a difference",
      { ...match, savedTable: "_CHANGEPORT_COUNTED_A1", savedUntil: at(0, 17) },
      {
        ...matched,
        detail: `The copy _CHANGEPORT_COUNTED_A1, saved when the counts differed, stays until ${formatDate(at(0, 17), now)}.`,
      },
    ],
  ];
  for (const [name, check, want] of cases) {
    test(name, () => {
      expect(rowCheckText(check, now)).toEqual(want as ReturnType<typeof rowCheckText>);
    });
  }
});

test("a date has its year unless it is this one", () => {
  expect(formatDate(at(0, 3), now)).not.toContain("2027");
  expect(formatDate(at(11, 28), now)).toContain("2026");
});

test("a range names the keys it holds", () => {
  const counts = { postgresRows: 1, snowflakeRows: 0 };
  expect(rangeText({ ...counts, after: "10", to: "20" })).toBe("after 10, up to 20");
  expect(rangeText({ ...counts, to: "20" })).toBe("up to 20");
  expect(rangeText({ ...counts, after: "10" })).toBe("after 10");
  expect(rangeText(counts)).toBe("All keys");
});
