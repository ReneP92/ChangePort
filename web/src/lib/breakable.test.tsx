import { describe, expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { breakable, nameBreaks } from "@/lib/breakable";

describe("breakable", () => {
  test("lets a topic's name wrap after its dots, underscores and hyphens", () => {
    expect(renderToStaticMarkup(<>{breakable("shop-1.public.order_items", nameBreaks)}</>)).toBe(
      "shop-<wbr/>1.<wbr/>public.<wbr/>order_<wbr/>items",
    );
  });

  test("lets an address wrap after a dot or before its port", () => {
    expect(
      renderToStaticMarkup(<>{breakable("bootstrap.acme.example:9094", /(?<=\.)|(?=:)/)}</>),
    ).toBe("bootstrap.<wbr/>acme.<wbr/>example<wbr/>:9094");
  });

  test("leaves a name without breaks as it is", () => {
    expect(renderToStaticMarkup(<>{breakable("orders", nameBreaks)}</>)).toBe("orders");
  });
});
