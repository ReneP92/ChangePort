import { expect, test } from "bun:test";
import { slotReading } from "@/lib/slot";
import { formatTime } from "@/lib/format";

test("slotReading says in one line whether the source reads its slot", () => {
  const now = Date.now();
  const behindSince = new Date(now).toISOString();
  const at = formatTime(behindSince);
  expect(slotReading({ active: true }, now)).toBe("Yes");
  expect(slotReading({ active: false }, now)).toBe("No");
  expect(slotReading({ active: true, behindSince }, now)).toBe(
    `Connected, but not reading since ${at}`,
  );
  expect(slotReading({ active: false, behindSince }, now)).toBe(`Not since ${at}`);
});
