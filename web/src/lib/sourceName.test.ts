import { describe, expect, test } from "bun:test";
import { sourceNameProblem } from "@/lib/sourceName";

describe("sourceNameProblem", () => {
  test("takes a name of lowercase letters, digits and dashes", () => {
    expect(sourceNameProblem("shop-app2", 40)).toBeNull();
    // An empty name is no problem yet, until the form is sent.
    expect(sourceNameProblem("", 40)).toBeNull();
  });
  test("says what is wrong", () => {
    expect(sourceNameProblem("a".repeat(41), 40)).toBe("Use at most 40 characters.");
    for (const name of ["Shop", "shop_app", "2shop", "shop-"]) {
      expect(sourceNameProblem(name, 40)).toBe(
        "Use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit.",
      );
    }
  });
});
