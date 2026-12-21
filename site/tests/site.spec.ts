import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { colors, names, subscriptions, topics, type App, type Source } from "../src/model.ts";

const wide = (page: Page) => (page.viewportSize()?.width ?? 0) >= 768;

/**
 * Stops the page's clock, which then moves only as the test runs it, not
 * with real time: the hero's story ticks once a second.
 */
async function holdClock(page: Page) {
  const time = new Date("2026-11-21T10:00:00Z");
  await page.clock.install({ time });
  await page.clock.pauseAt(new Date(time.getTime() + 10));
}

/**
 * Scrolls the hero's map into view, and waits until the page knows: its
 * story only plays while in view. An observer of the test's own reports in
 * the same step as the page's, after it.
 */
async function storyInView(page: Page) {
  await page.locator("[data-streams]").scrollIntoViewIfNeeded();
  await page.evaluate(
    () =>
      new Promise<void>((resolve) =>
        new IntersectionObserver((entries, observer) => {
          if (entries.some((entry) => entry.isIntersecting)) {
            observer.disconnect();
            resolve();
          }
        }).observe(document.querySelector("[data-streams]")!),
      ),
  );
}

/** The docs' pages the tests visit: each kind of page once. */
const docs = [
  "/docs/",
  "/docs/connecting.html",
  "/docs/postgres.html",
  "/docs/topics.html",
  "/docs/troubleshooting/",
  "/docs/troubleshooting/consumer-too-slow.html",
];

/** Every page of the site; 404.html is what the host serves for an unknown address. */
const pages = ["/", "/privacy.html", "/terms.html", "/404.html", ...docs];

// Each page's Content-Security-Policy (vite.config.ts) lets its own scripts
// and styles run, and nothing it does is refused.
for (const path of pages) {
  test(`${path} runs under its Content-Security-Policy`, async ({ page }) => {
    await page.addInitScript(() => {
      const window = globalThis as unknown as {
        violations: string[];
        addEventListener(type: string, listener: (event: Event) => void): void;
      };
      window.violations = [];
      window.addEventListener("securitypolicyviolation", (event) => {
        const violation = event as unknown as { violatedDirective: string; blockedURI: string };
        window.violations.push(`${violation.violatedDirective} ${violation.blockedURI}`);
      });
    });
    await page.goto(path);
    await page.waitForLoadState("networkidle");
    const policy = page.locator('meta[http-equiv="Content-Security-Policy"]');
    await expect(policy).toHaveAttribute("content", /script-src 'self' 'sha256-/);
    // The inline script ran: it marks the page for the animations.
    await expect(page.locator("html")).toHaveClass(/\bjs\b/);
    expect(
      await page.evaluate(() => (globalThis as unknown as { violations: string[] }).violations),
    ).toEqual([]);
  });
}

test("the 404 page leads home, and keeps out of search engines", async ({ page }) => {
  await page.goto("/404.html");
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("There is no such page");
  await expect(page.locator('meta[name="robots"]')).toHaveAttribute("content", "noindex");
  await page.getByRole("main").getByRole("link", { name: "Go to the home page" }).click();
  await expect(page).toHaveURL(/\/$/);
});

test("the hero's map draws its sources, Changeport and apps, with changes moving between them", async ({
  page,
}) => {
  await page.goto("/");
  test.skip((page.viewportSize()?.width ?? 0) < 640, "Phones get the streams as a column");
  const map = page.locator(".flow-map:visible");
  await expect(map).toHaveAttribute("role", "img");
  await expect(map.locator(".flow-name")).toHaveText(
    [...(Object.keys(topics) as Source[]), ...(Object.keys(subscriptions) as App[])].map(
      (id) => names[id],
    ),
  );
  for (const name of Object.values(names)) {
    await expect(map).toHaveAttribute("aria-label", new RegExp(name));
  }
  await expect(map.locator(".flow-card").first()).toHaveCSS(
    "background-color",
    "rgb(255, 255, 255)",
  );
  const moving = await map
    .locator(".flow-dots")
    .evaluateAll((lines) =>
      lines.every((line) => getComputedStyle(line).animationName === "flow-dots"),
    );
  expect(moving).toBe(true);
});

test("phones get the hero's streams as a column, with every reader", async ({ page }) => {
  // The story waits, so that the column shows the page's own state.
  await holdClock(page);
  await page.goto("/");
  test.skip((page.viewportSize()?.width ?? 0) >= 640, "Wider screens get the map");
  const column = page.locator("[data-scene] [role=img]:visible");
  await expect(column).toHaveAccessibleName(
    /subscribed to them: billing, fraud-checks and search-indexer, and loads shop\.public\.orders into Snowflake: analytics\. Here search-indexer, then Postgres: shop, falls behind and catches up; In plain words says which, right now\.$/,
  );
  await expect(column.locator(".stream-label")).toHaveText(
    [
      "Postgres: shop",
      "checkout-api",
      "payments-api",
      "billing",
      "fraud-checks",
      "search-indexer",
      "Snowflake: analytics",
    ],
    { useInnerText: true },
  );
  await expect(column.locator('[data-chip="search"]')).toHaveClass(/is-behind/);
  await expect(column.locator("[data-say]:visible")).toHaveText("search-indexer is falling behind");
});

test("phones keep the hero's column one height through its story", async ({ page }) => {
  await holdClock(page);
  await page.goto("/");
  test.skip(wide(page) || (page.viewportSize()?.width ?? 0) >= 640, "Wider screens get the map");
  await storyInView(page);
  const column = page.locator("[data-scene] [role=img]:visible");
  const height = (await column.boundingBox())!.height;
  // One second at a time through the whole story, both alerts and the quiet between.
  for (let second = 0; second < 32; second++) {
    await page.clock.runFor(1_000);
    expect((await column.boundingBox())!.height, `at second ${second}`).toBe(height);
  }
});

test("the phone column and the plain words route as the model does", async ({ page }) => {
  await page.goto("/");
  const sources = Object.keys(topics) as Source[];
  const apps = Object.keys(subscriptions) as App[];
  const readers = (source: Source) =>
    apps.filter((app) => subscriptions[app].includes(source)).map((app) => names[app]);
  const rgb = (hex: string) =>
    `rgb(${[1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16)).join(", ")})`;

  const rows = page.locator(".stream-topic");
  await expect(rows).toHaveText(sources.map((s) => `${topics[s]}to ${readers(s).join(", ")}`));
  for (const [i, source] of sources.entries()) {
    await expect(rows.nth(i).locator(".rounded-xs")).toHaveCSS(
      "background-color",
      rgb(colors[source]),
    );
  }
  // Each reader's dots, in the column, are its sources'.
  for (const app of apps) {
    const want = subscriptions[app].map((s) => rgb(colors[s]));
    for (const chip of await page
      .locator(".stream-label")
      .filter({ hasText: new RegExp(`^${names[app]}`) })
      .all()) {
      const dots = await chip
        .locator(".rounded-full")
        .evaluateAll((spans) => spans.map((span) => getComputedStyle(span).backgroundColor));
      expect(dots, names[app]).toEqual(want);
    }
  }
  // Each wire on the map carries its sources' changes, in their colors.
  for (const id of [...sources, ...apps]) {
    const from = id in topics ? [id as Source] : subscriptions[id as App];
    const dots = page.locator(`[data-wire="${id}"] .flow-dots`);
    await expect(dots).toHaveCount(from.length);
    for (const [i, source] of from.entries()) {
      await expect(dots.nth(i)).toHaveAttribute("data-from", source);
      await expect(dots.nth(i)).toHaveCSS("stroke", rgb(colors[source]));
    }
  }
  const plain = await page
    .locator("[data-plain] li > span:first-child")
    .evaluateAll((rows) => rows.map((row) => row.textContent.replace(/\s+/g, " ").trim()));
  expect(plain).toEqual(
    apps.map(
      (app) => `${names[app]} reads ${subscriptions[app].map((s) => topics[s]).join(" and ")}`,
    ),
  );
});

test("the hero's story goes on from the page's state, and raises and clears alerts", async ({
  page,
}) => {
  await holdClock(page);
  await page.goto("/");
  await storyInView(page);
  const card = (id: string) => page.locator(`.flow-card[data-chip="${id}"]`);
  const status = page.locator('[data-status="search"]');
  const pg = page.locator('[data-scene] [data-chip="pg"]:visible');
  // search-indexer, behind as the page starts, falls further behind.
  await page.clock.runFor(1_000);
  await expect(status).toHaveText("falling behind");
  await expect(status).toHaveClass(/is-severe/);
  if (wide(page)) {
    await expect(card("search")).toHaveClass(/is-severe/);
    await expect(card("search").locator(".flow-detail")).toBeVisible();
    await expect(card("search").locator(".flow-detail")).toHaveText(
      "1,085 changes wait for it to read them.",
    );
    await expect(page.locator('[data-queue="search"] .level.on')).toHaveCount(7);
  }
  // Then it catches up, and all is quiet.
  await page.clock.runFor(6_000);
  await expect(status).toHaveText("up to date");
  await expect(pg).not.toHaveClass(/is-behind/);
  await expect(page.locator('[data-plain] [data-say="none"]')).not.toHaveAttribute("hidden");
  if (wide(page)) {
    await expect(page.locator('[data-behind="search"]')).toHaveText("Up to date");
    await expect(card("search").locator(".flow-detail")).toBeHidden();
  }
  // Then Postgres: shop falls behind.
  await page.clock.runFor(7_000);
  await expect(pg).toHaveClass(/is-behind/);
  await expect(page.locator('[data-plain] [data-say="pg"]')).not.toHaveAttribute("hidden");
  // The latest change has moved on to the fourth, one every four seconds.
  await expect(page.locator("[data-latest]:visible")).toHaveText(
    "Postgres: shop · Order #48214 was placed",
  );
  if (wide(page)) {
    await expect(card("pg").locator(".flow-detail")).toBeVisible();
    await expect(card("pg").locator(".flow-kind")).toBeHidden();
  }
});

test("the hero's latest change reads label first, and keeps its height as it moves on", async ({
  page,
}) => {
  await holdClock(page);
  await page.goto("/");
  await storyInView(page);
  const label = page.getByText("Latest change", { exact: true });
  const latest = page.locator("[data-latest]:visible");
  const [labelBox, latestBox] = [await label.boundingBox(), await latest.boundingBox()];
  // Beside the change on one row where the figure is wide enough, else above it.
  expect(
    labelBox!.x + labelBox!.width <= latestBox!.x || labelBox!.y + labelBox!.height <= latestBox!.y,
  ).toBe(true);
  const row = label.locator("..");
  const height = (await row.boundingBox())!.height;
  for (let turn = 0; turn < 4; turn++) {
    await page.clock.runFor(4_000);
    expect((await row.boundingBox())!.height).toBe(height);
  }
});

test("the hero tells its streams in plain words, and back", async ({ page }) => {
  await page.goto("/");
  const figure = page.getByRole("figure", { name: "Your streams, right now", exact: true });
  const flow = figure.getByRole("button", { name: "Flow" });
  const words = figure.getByRole("button", { name: "In plain words" });
  await expect(page.locator("[data-clock]")).toHaveText(/^\d\d:\d\d:\d\d$/);
  await expect(flow).toHaveAttribute("aria-pressed", "true");
  await expect(figure.locator("[data-plain]")).toBeHidden();

  await words.click();
  await expect(words).toHaveAttribute("aria-pressed", "true");
  await expect(flow).toHaveAttribute("aria-pressed", "false");
  await expect(figure.locator("[data-plain]")).toBeVisible();
  await expect(figure.locator("[data-scene]")).toBeHidden();
  await expect(figure.locator("[data-scene]")).toHaveJSProperty("inert", true);
  const results = await new AxeBuilder({ page }).include("[data-streams]").analyze();
  expect(results.violations.map((v) => v.id)).toEqual([]);

  await flow.focus();
  await page.keyboard.press("Enter");
  await expect(flow).toHaveAttribute("aria-pressed", "true");
  await expect(figure.locator("[data-scene]")).toBeVisible();
  await expect(figure.locator("[data-plain]")).toHaveJSProperty("inert", true);
});

test("the hero's plain words never leave its streams with a gap below them", async ({ page }) => {
  await page.goto("/");
  // The two views share one place, as tall as the taller of them, which
  // should be the streams: their content, measured with each view's padding
  // and border.
  for (const width of [320, 360, 412, 480, 640, 1024, 1280]) {
    await page.setViewportSize({ width, height: 900 });
    const [scene, plain] = await page.evaluate(() =>
      ["[data-scene]", "[data-plain]"].map((selector) => {
        const view = document.querySelector<HTMLElement>(selector)!;
        const style = getComputedStyle(view);
        const edges = ["paddingTop", "paddingBottom", "borderTopWidth", "borderBottomWidth"]
          .map((edge) => parseFloat(style[edge as keyof CSSStyleDeclaration] as string))
          .reduce((sum, edge) => sum + edge);
        const children = [...view.children].map((child) => child.getBoundingClientRect());
        return (
          edges +
          Math.max(...children.map((box) => box.bottom)) -
          Math.min(...children.filter((box) => box.height).map((box) => box.top))
        );
      }),
    );
    expect(plain, `at ${width}px`).toBeLessThanOrEqual(scene! + 1.5);
  }
});

test("the hero fills the first screen, so the next section starts at the fold", async ({
  page,
}) => {
  test.skip((page.viewportSize()?.width ?? 0) < 1024, "Phones scroll on through the hero");
  // Laptops down to 720 high, where the hero tightens, up to tall screens.
  for (const width of [1024, 1280, 1440]) {
    for (const height of [720, 768, 800, 900, 1000]) {
      await page.setViewportSize({ width, height });
      await page.goto("/");
      // Measured in the site's own font, which lays the hero out.
      await page.evaluate(() => document.fonts.ready);
      const bottom = await page
        .locator("main > section")
        .first()
        .evaluate((hero) => hero.getBoundingClientRect().bottom);
      expect(Math.round(bottom), `at ${width}x${height}`).toBe(height);
    }
  }
});

test("the lag simulator alerts past a minute behind, and resolves", async ({ page }) => {
  await page.goto("/#lag");
  const simulator = page.locator("[data-lag]");
  const alert = simulator.locator("[data-lag-alert]");
  await expect(alert).toHaveText(/more than 1 minute behind/);

  await simulator.getByLabel("How fast search-indexer reads").fill("50");
  await expect(simulator.locator("[data-lag-speed]")).toHaveText("50% of writes");
  await expect(simulator.locator("[data-lag-status]")).toHaveText("Falling behind");
  // Half the write rate, at 20 times real time, is a minute behind in 6 s.
  await expect(alert).toContainText("Consumer group search-indexer is", { timeout: 15_000 });
  await expect(alert).toContainText(/is \dm \d+s behind on orders/);
  await expect(simulator.locator("[data-lag-time]")).toHaveText(/^\d+ min \d+ s$/);
  await expect(simulator.locator("[data-lag-messages]")).toHaveText(/^\d{2},\d{3}$/);

  await simulator.getByLabel("How fast search-indexer reads").fill("150");
  await expect(simulator.locator("[data-lag-status]")).toHaveText("Catching up");
  await expect(alert).toHaveText(/Resolved/, { timeout: 15_000 });
  await expect(simulator.locator("[data-lag-status]")).toHaveText("Caught up", { timeout: 15_000 });
  await expect(simulator.locator("[data-lag-messages]")).toHaveText("0");
});

test("each change in the table lands in the topic, and nothing moves", async ({ page }) => {
  await page.goto("/#how");
  const demo = page.locator("[data-cdc]");
  const newest = demo.locator("[data-cdc-messages] > li").first();
  await expect(newest).toContainText("41");
  const height = (await demo.boundingBox())?.height;
  // The next change lands as the newest message, at the next offset.
  await expect(newest).toContainText("42", { timeout: 8_000 });
  await expect(newest).toContainText(/^(insert|update) 104\d /);
  await expect(demo.locator("[data-cdc-messages] > li")).toHaveCount(4);
  await expect(demo.locator("[data-cdc-rows] > div")).toHaveCount(4);
  expect((await demo.boundingBox())?.height).toBe(height);
});

test("the console tour switches screens by click and arrow keys", async ({ page }) => {
  await page.goto("/#tour");
  const tour = page.locator("[data-tour]");
  const tab = (name: string) => tour.getByRole("tab", { name });
  await expect(tab("Overview")).toHaveAttribute("aria-selected", "true");
  await expect(page.locator("#panel-overview")).toBeVisible();
  await expect(page.locator("#panel-topology")).toBeHidden();

  await tab("Data flow").click();
  await expect(tab("Data flow")).toHaveAttribute("aria-selected", "true");
  await expect(page.locator("#panel-topology")).toBeVisible();
  await expect(page.locator("#panel-overview")).toBeHidden();

  await page.keyboard.press("ArrowLeft");
  await expect(tab("What changed")).toBeFocused();
  await expect(page.locator("#panel-timeline")).toBeVisible();
  await page.keyboard.press("Home");
  await expect(tab("Overview")).toBeFocused();
  await page.keyboard.press("End");
  await expect(tab("Data flow")).toHaveAttribute("aria-selected", "true");
});

test("the console tour shows the console in the site's theme", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "dark" });
  await page.goto("/#tour");
  const shown = page.locator("#panel-overview img").locator("visible=true");
  await expect(shown).toHaveCount(1);
  await expect(shown).toHaveJSProperty("complete", true);
  expect(await shown.evaluate((img: HTMLImageElement) => img.currentSrc)).toMatch(/-dark[-.]/);
  await page.emulateMedia({ colorScheme: "light" });
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await expect(shown).toHaveJSProperty("complete", true);
  expect(await shown.evaluate((img: HTMLImageElement) => img.currentSrc)).not.toMatch(/-dark/);
});

test("the console tour moves on by itself on wide screens", async ({ page }) => {
  test.skip(!wide(page), "Phones show one screen until someone picks another");
  await page.goto("/");
  await page.locator("[data-tour]").scrollIntoViewIfNeeded();
  const lag = page.locator("[data-tour]").getByRole("tab", { name: "Lag in time" });
  await expect(lag).toHaveAttribute("aria-selected", "true", { timeout: 12_000 });
});

test("the questions open and close", async ({ page }) => {
  await page.goto("/#faq");
  const question = page.locator(".faq details").filter({ hasText: "What runs under the hood?" });
  await question.locator("summary").click();
  await expect(question.getByText("There is no Changeport SDK")).toBeVisible();
  await question.locator("summary").click();
  await expect(question.getByText("There is no Changeport SDK")).toBeHidden();
});

test("the header's buttons start with the theme, and end with the hero's streams", async ({
  page,
}) => {
  test.skip(!wide(page), "Phones keep the theme in the menu, and the streams in the column");
  await page.goto("/");
  const buttons = page.locator("[data-header] .ml-auto > :visible");
  await expect(buttons).toHaveText(["Dark mode", "Sign in", "Start a trial"]);
  const right = async (selector: string) => {
    const box = (await page.locator(selector).first().boundingBox())!;
    return Math.round(box.x + box.width);
  };
  expect(await right("[data-header] .ml-auto")).toBe(await right("[data-streams]"));
  // Pages without the hero keep the header's buttons to the column.
  await page.goto("/docs/connecting.html");
  const column = await page
    .locator("[data-header] > div")
    .evaluate((e) =>
      Math.round(e.getBoundingClientRect().right - parseFloat(getComputedStyle(e).paddingRight)),
    );
  expect(await right("[data-header] .ml-auto")).toBe(column);
});

test("phones get a menu, and nothing scrolls sideways", async ({ page }) => {
  await page.goto("/");
  const width = await page.evaluate(() => document.documentElement.scrollWidth);
  expect(width).toBeLessThanOrEqual(page.viewportSize()?.width ?? 0);
  test.skip(wide(page), "Wide screens show the navigation itself");
  await page.locator("summary", { hasText: "Menu" }).click();
  await page
    .getByRole("navigation", { name: "Site" })
    .getByRole("link", { name: "The console" })
    .click();
  await expect(page).toHaveURL(/#tour$/);
  // The menu closes, so that it does not cover where it led.
  await expect(page.getByRole("navigation", { name: "Site" })).toBeHidden();
});

test("the docs show examples in several languages as tabs, and remember the choice", async ({
  page,
}) => {
  await page.goto("/docs/connecting.html");
  // One group of programs that read a topic, one of those that write to one.
  const [reading, writing] = [
    page.locator("[data-code-tabs]").first(),
    page.locator("[data-code-tabs]").last(),
  ];
  const tabs = reading.getByRole("tablist", { name: "Language" }).getByRole("tab");
  await expect(tabs).toHaveText(["Java", "Python", "Go", "Node.js", "Command line"]);
  await expect(writing.getByRole("tab")).toHaveText(["Java", "Python", "Go", "Node.js"]);
  await expect(tabs.first()).toHaveAttribute("aria-selected", "true");
  const panel = reading.getByRole("tabpanel");
  await expect(panel).toHaveCount(1);
  await expect(panel).toContainText("The Java client reads client.properties as it is.");

  await reading.getByRole("tab", { name: "Python" }).click();
  await expect(panel).toContainText("pip install confluent-kafka");
  await expect(panel).not.toContainText("The Java client");
  // The arrow keys move along the tabs, and choose as they go.
  await page.keyboard.press("ArrowRight");
  await expect(reading.getByRole("tab", { name: "Go" })).toBeFocused();
  await expect(panel).toContainText("go get github.com/twmb/franz-go");
  await expect(writing.getByRole("tabpanel")).toContainText("producer.ProduceSync");
  // Tab leads into the panel, to what shows there.
  await page.keyboard.press("Tab");
  await expect(page.locator(":focus")).toHaveText("franz-go");
  // A link elsewhere on the page keeps the choice.
  await page.evaluate(() => (location.hash = "#if-you-cannot-connect"));
  await expect(reading.getByRole("tab", { name: "Go" })).toHaveAttribute("aria-selected", "true");

  // The next visit starts with the last choice, and a link opens its tab.
  await page.reload();
  await expect(reading.getByRole("tab", { name: "Go" })).toHaveAttribute("aria-selected", "true");

  // A choice in the second group changes the first one's height too, and
  // stays under the reader's pointer.
  const java = writing.getByRole("tab", { name: "Java" });
  await java.scrollIntoViewIfNeeded();
  const before = (await java.boundingBox())!.y;
  await java.click();
  await expect(panel).toContainText("The Java client");
  expect(Math.abs((await java.boundingBox())!.y - before)).toBeLessThanOrEqual(1);

  await page.goto("/docs/consumer-groups.html");
  await page.locator('a[href$="connecting.html#command-line"]').first().click();
  await expect(page.getByRole("tab", { name: "Command line" })).toHaveAttribute(
    "aria-selected",
    "true",
  );
  const list = reading.getByRole("tablist", { name: "Language" });
  await expect(list).toBeInViewport();
  // Every tab fits, on a phone too.
  const [listBox, tabBox] = [
    await list.boundingBox(),
    await page.getByRole("tab", { name: "Command line" }).boundingBox(),
  ];
  expect(tabBox!.x + tabBox!.width).toBeLessThanOrEqual(listBox!.x + listBox!.width);
});

/** The theme's button a reader can reach: the header's, or on a phone the menu's. */
async function themeButton(page: Page) {
  if (!wide(page)) {
    await page.locator("summary", { hasText: "Menu" }).click();
  }
  return page.getByRole("button", { name: "Dark mode" }).locator("visible=true");
}

test("the site follows the system's theme until the reader turns it, and remembers", async ({
  page,
}) => {
  const html = page.locator("html");
  await page.emulateMedia({ colorScheme: "dark" });
  await page.goto("/");
  await expect(html).toHaveAttribute("data-theme", "dark");
  await page.emulateMedia({ colorScheme: "light" });
  await expect(html).toHaveAttribute("data-theme", "light");
  await page.emulateMedia({ colorScheme: "dark" });
  await expect(html).toHaveAttribute("data-theme", "dark");

  const button = await themeButton(page);
  await expect(button).toHaveAttribute("aria-pressed", "true");
  await button.click();
  await expect(html).toHaveAttribute("data-theme", "light");
  await expect(button).toHaveAttribute("aria-pressed", "false");
  // The choice holds over the system's, on this page and the next. Each
  // change of the system's is waited for, as Chromium tells the page a
  // frame later, and two within a frame cancel out.
  await page.evaluate(() => {
    const changes = globalThis as unknown as { changes: number };
    changes.changes = 0;
    matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => changes.changes++);
  });
  for (const [i, colorScheme] of (["light", "dark"] as const).entries()) {
    await page.emulateMedia({ colorScheme });
    await expect
      .poll(() => page.evaluate(() => (globalThis as unknown as { changes: number }).changes))
      .toBe(i + 1);
  }
  await expect(html).toHaveAttribute("data-theme", "light");
  await page.goto("/docs/connecting.html");
  await expect(html).toHaveAttribute("data-theme", "light");
  await (await themeButton(page)).click();
  await page.reload();
  await expect(html).toHaveAttribute("data-theme", "dark");
});

test("the theme turns over where the browser refuses the page its storage", async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, "localStorage", {
      get() {
        throw new DOMException("Refused", "SecurityError");
      },
    });
  });
  await page.emulateMedia({ colorScheme: "dark" });
  await page.goto("/");
  await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
  await (await themeButton(page)).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
});

test("the docs lead from page to page, and nothing scrolls sideways", async ({ page }) => {
  await page.goto("/");
  if (wide(page)) {
    await page
      .getByRole("navigation", { name: "Site" })
      .getByRole("link", { name: "Docs" })
      .click();
  } else {
    await page.locator("summary", { hasText: "Menu" }).click();
    await page
      .getByRole("navigation", { name: "Site" })
      .getByRole("link", { name: "Docs" })
      .click();
  }
  await expect(page).toHaveURL(/\/docs\/$/);
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Changeport docs");
  await expect(page).toHaveTitle("Changeport docs");

  // The navigation is beside the page on wide screens, and behind a menu on
  // phones; either way it marks the page shown.
  if (!wide(page)) {
    await page.locator("summary", { hasText: "All docs" }).click();
  }
  const navigation = page.getByRole("navigation", { name: "Docs" }).locator("visible=true");
  await expect(navigation.getByRole("link", { name: "Changeport docs" })).toHaveAttribute(
    "aria-current",
    "page",
  );
  // The troubleshooting pages show only among themselves.
  await expect(navigation.getByRole("link", { name: /can't keep up/ })).toHaveCount(0);
  await navigation.getByRole("link", { name: "Topics, partitions and keys" }).click();
  await expect(page).toHaveURL(/\/docs\/topics\.html$/);
  await expect(page).toHaveTitle("Topics, partitions and keys: Changeport docs");

  // A link to a section of another page lands on that section.
  await page
    .getByRole("main")
    .getByRole("link", { name: "one partition gets most of the messages" })
    .click();
  await expect(page).toHaveURL(/\/docs\/troubleshooting\/hot-partition\.html$/);
  await page.getByRole("link", { name: /^Next/ }).click();
  await expect(page.getByRole("heading", { level: 1 })).toContainText("more partitions");

  for (const path of docs) {
    await page.goto(path);
    const width = await page.evaluate(() => document.documentElement.scrollWidth);
    expect(width, path).toBeLessThanOrEqual(page.viewportSize()?.width ?? 0);
  }
});

test.describe("with reduced motion", () => {
  test.use({ reducedMotion: "reduce" });

  test("the hero's story keeps the page's state", async ({ page }) => {
    await holdClock(page);
    await page.goto("/");
    await storyInView(page);
    await page.clock.runFor(20_000);
    await expect(page.locator('[data-status="search"]')).toHaveText("falling behind");
    await expect(page.locator('[data-plain] [data-say="search"]')).not.toHaveAttribute("hidden");
    await expect(page.locator("[data-latest]:visible")).toContainText("Order #48213");
    if (wide(page)) {
      await expect(page.locator('.flow-card[data-chip="search"] .flow-detail')).toBeVisible();
    }
  });

  test("the hero keeps still, and every section shows", async ({ page }) => {
    await page.goto("/");
    const running = await page
      .locator("[data-streams]")
      .evaluate((figure) => figure.getAnimations({ subtree: true }).length);
    expect(running).toBe(0);
    await page.locator("[data-cdc]").scrollIntoViewIfNeeded();
    await page.waitForTimeout(3_500);
    await expect(page.locator("[data-cdc-messages] > li").first()).toContainText("41");
    await page.locator("#faq").scrollIntoViewIfNeeded();
    await expect(page.getByRole("heading", { name: "Good to know" })).toHaveCSS("opacity", "1");
  });
});

test.describe("every page, fully shown", () => {
  // With reduced motion nothing waits to rise into view, so that axe sees
  // every element, which Lighthouse's audit of the first screen does not.
  test.use({ reducedMotion: "reduce" });

  for (const colorScheme of ["light", "dark"] as const) {
    for (const path of pages) {
      test(`${path} has no accessibility violations in the ${colorScheme} theme`, async ({
        page,
      }) => {
        await page.emulateMedia({ colorScheme });
        await page.goto(path);
        await expect(page.locator("html")).toHaveAttribute("data-theme", colorScheme);
        const results = await new AxeBuilder({ page }).analyze();
        expect(
          results.violations.map(
            (v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`,
          ),
        ).toEqual([]);
      });
    }
  }
});

test.describe("without JavaScript", () => {
  test.use({ javaScriptEnabled: false });

  test("the docs show every language's example, one after another", async ({ page }) => {
    await page.goto("/docs/connecting.html");
    for (const list of await page.locator("[data-tablist]").all()) {
      await expect(list).toBeHidden();
    }
    const headings = page.locator("[data-panel] > h3");
    const languages = ["Java#", "Python#", "Go#", "Node.js#"];
    await expect(headings).toHaveText([...languages, "Command line#", ...languages]);
    for (const heading of await headings.all()) {
      await expect(heading).toBeVisible();
    }
  });

  test("every section and every console screen shows", async ({ page }) => {
    await page.goto("/");
    for (const heading of ["Know how far behind every reader is. In minutes.", "Good to know"]) {
      await expect(page.getByRole("heading", { name: heading })).toHaveCSS("opacity", "1");
    }
    for (const panel of ["overview", "lag", "timeline", "topology"]) {
      await expect(page.locator(`#panel-${panel}`)).toBeVisible();
    }
    // Stacked, not on top of each other: the next panel starts where the
    // first ends. Both are measured at once, as the page above them may
    // still move by a pixel while its fonts load, and the edges meet at
    // fractions of a pixel.
    const [overview, lag] = await page.evaluate(() =>
      ["overview", "lag"].map((panel) =>
        document.getElementById(`panel-${panel}`)!.getBoundingClientRect().toJSON(),
      ),
    );
    expect(lag.top).toBeGreaterThanOrEqual(overview.bottom - 1);
  });

  test("the hero shows its streams, and no toggle or clock that need the script", async ({
    page,
  }) => {
    await page.goto("/");
    await expect(page.locator("[data-scene]")).toBeVisible();
    await expect(page.locator("[data-view-toggle]")).toBeHidden();
    await expect(page.locator("[data-clock]")).toBeHidden();
    for (const button of await page.locator("[data-theme-toggle]").all()) {
      await expect(button).toBeHidden();
    }
  });
});
