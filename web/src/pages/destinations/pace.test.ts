import { describe, expect, test } from "bun:test";
import type { Destination, DestinationOptions } from "@/api/client";
import { paceChange, paceChoices, paceValue } from "@/pages/destinations/pace";

const options: DestinationOptions = {
  streaming: { creditsPerMonth: 900 },
  paces: [
    { intervalSeconds: 300, label: "Every 5 minutes", creditsPerMonth: 150 },
    { intervalSeconds: 86400, label: "Once a day", creditsPerMonth: 0.5 },
  ],
  defaultIntervalSeconds: 300,
  maxTables: 200,
  maxNameLength: 40,
  egressAddresses: [],
};

const destination = (mode: Destination["mode"], intervalSeconds: number) =>
  ({ mode, intervalSeconds }) as Destination;

describe("the choices of how often tables catch up", () => {
  test("offer streaming first, each with its credits", () => {
    expect(paceChoices(options)).toEqual([
      {
        value: "streaming",
        label: "Streaming",
        cost: "About 900 credits a month",
        costDepends: "for a source busy around the clock, less if it has quiet hours",
      },
      { value: "300", label: "Every 5 minutes", cost: "About 150 credits a month" },
      { value: "86400", label: "Once a day", cost: "Under a credit a month" },
    ]);
  });

  test("keep a pace the destination has and that is no longer offered", () => {
    const choices = paceChoices(options, destination("Batch", 60));
    expect(choices.map((c) => c.label)).toEqual([
      "Streaming",
      "Every minute",
      "Every 5 minutes",
      "Once a day",
    ]);
    expect(choices[1]).toEqual({ value: "60", label: "Every minute" });
    expect(paceChoices(options, destination("Streaming", 60))).toHaveLength(3);
    expect(paceChoices(options, destination("Batch", 300))).toHaveLength(3);
  });

  test("change the mode, and in batch the pace", () => {
    expect(paceChange("streaming")).toEqual({ mode: "Streaming" });
    expect(paceChange("3600")).toEqual({ mode: "Batch", intervalSeconds: 3600 });
  });

  test("show what a destination has, whatever pace it keeps while it streams", () => {
    expect(paceValue(destination("Streaming", 900))).toBe("streaming");
    expect(paceValue(destination("Batch", 900))).toBe("900");
  });
});
