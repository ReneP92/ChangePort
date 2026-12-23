import { expect, test } from "@playwright/test";
import { readFixtures } from "./fixtures";
import {
  card,
  connect,
  expectFits,
  expectNoSidewaysScroll,
  kafka,
  openEnvironment,
  openOverview,
  openWorkspaceMenu,
} from "./helpers";

// The overview of customer A's cluster, which the setup waits to be ready.

let fixtures: ReturnType<typeof readFixtures>;
test.beforeAll(() => {
  fixtures = readFixtures();
});

test("an admin downloads client.properties and produces with it", async ({ page }, testInfo) => {
  test.setTimeout(4 * 60_000);
  await openOverview(page, fixtures.users.adminA);
  const a = fixtures.customers.a;
  const bootstrap = `bootstrap.${a.id}.kafka.changeport.test:9094`;
  const main = page.getByRole("main");
  await expect(main.getByText("The broker is ready; every partition is in sync")).toBeVisible();

  // How to connect has a page of its own, in the sidebar.
  await openEnvironment(page, "production", "Connect");
  await expect(page).toHaveURL(/\/e\/production\/connect$/);
  await expect(card(page, "Connection").getByText(bootstrap)).toBeVisible();
  const downloading = page.waitForEvent("download");
  await card(page, "Connection")
    .getByRole("button", { name: "Download client.properties" })
    .click();
  const download = await downloading;
  expect(download.suggestedFilename()).toBe("client.properties");
  const properties = testInfo.outputPath("client.properties");
  await download.saveAs(properties);

  // A client outside the cluster connects with nothing but the file.
  // Longer than any column could hold, which the table must not push its
  // numbers out of view for.
  const topic = `overview-${fixtures.run}.public.customer_order_line_items_with_their_shipping_and_billing_addresses`;
  const config = connect(a.id);
  kafka(a.id, properties, "kafka-topics.sh", [
    ...config,
    "--create",
    "--topic",
    topic,
    "--partitions",
    "3",
  ]);
  kafka(
    a.id,
    properties,
    "kafka-console-producer.sh",
    [...config, "--topic", topic],
    "one\ntwo\nthree\n",
  );

  // The examples read it once picked, and for the formats a custom source
  // doesn't take, write to it.
  await page.reload();
  const reading = card(page, "Read a topic");
  const writing = card(page, "Write without a source");
  await expect(writing.getByRole("tab")).toHaveCount(0);
  await writing.getByRole("button", { name: "Show examples" }).click();
  for (const [examples, client] of [
    [reading, "consumer.subscribe"],
    [writing, "producer.produce"],
  ] as const) {
    await examples.getByRole("combobox", { name: "Topic" }).click();
    await page.getByRole("option", { name: topic, exact: true }).click();
    await expect(examples).toContainText(`export TOPIC=${topic}`);
    await expect(examples).toContainText(client);
  }
  await expectNoSidewaysScroll(page);

  // An app that writes is sent to add a source instead.
  await main.getByRole("link", { name: "Add a custom source" }).click();
  await expect(page).toHaveURL(/\/e\/production\/sources\/new\/custom$/);
  await expect(page.getByRole("heading", { name: "Add a custom source" })).toBeVisible();

  // The topic shows on the overview, with its size once the brokers'
  // metrics have it, and tiered once the agent's next pass turns it on.
  await openEnvironment(page, "production");
  const row = main.getByRole("row").filter({ hasText: topic });
  await expect(async () => {
    await page.reload();
    await expect(row).toBeVisible();
    await expect(row.getByRole("cell").nth(5)).not.toHaveText("–");
    await expect(row.getByText("Tiered")).toBeVisible();
  }).toPass({ timeout: 150_000, intervals: [10_000] });
  await expect(row.getByRole("cell").nth(2)).toHaveText("3");
  await expectFits(main.locator("#topics table"));
});

// A user belongs to one organization, their company's: the sidebar's
// workspace menu names it and leads to its team, with no other organization
// to switch to.
test("the sidebar names the user's one organization", async ({ page }) => {
  await openOverview(page, fixtures.users.adminA);
  const workspace = page.getByRole("button", { name: "Workspace menu" });
  await expect(workspace).toHaveText(`E2E ${fixtures.run} A`);
  await expect(page.locator(".cl-organizationSwitcherTrigger")).toHaveCount(0);
  const menu = await openWorkspaceMenu(page);
  await expect(menu).toContainText(fixtures.users.adminA.email);
  await menu.getByRole("menuitem", { name: "Team" }).click();
  await expect(page).toHaveURL(/\/team$/);
  await expect(page.getByRole("heading", { name: "Team", level: 1 })).toBeVisible();
});

test("a member sees how to connect, but not the credentials", async ({ page }) => {
  await openOverview(page, fixtures.users.memberA);
  await openEnvironment(page, "production", "Connect");
  const main = page.getByRole("main");
  const connection = card(page, "Connection");
  await expect(
    connection.getByText(`bootstrap.${fixtures.customers.a.id}.kafka.changeport.test:9094`),
  ).toBeVisible();
  await expect(main.getByRole("button", { name: "Download client.properties" })).toHaveCount(0);
  await expect(connection.getByText("Ask an admin of your organization")).toBeVisible();
  await expect(main.getByRole("link", { name: "Add a custom source" })).toHaveCount(0);
  await main.getByRole("link", { name: "See the sources" }).click();
  await expect(page).toHaveURL(/\/e\/production\/sources$/);
});

test("the throughput chart switches ranges", async ({ page }) => {
  await openOverview(page, fixtures.users.memberA);
  const ranges = page.getByRole("group", { name: "Range" });
  await expect(ranges.getByRole("button", { name: "1h" })).toHaveAttribute("aria-pressed", "true");
  await ranges.getByRole("button", { name: "24h" }).click();
  await expect(ranges.getByRole("button", { name: "24h" })).toHaveAttribute("aria-pressed", "true");
  await expect(ranges.getByRole("button", { name: "1h" })).toHaveAttribute("aria-pressed", "false");
});
