import { expect, test, type APIRequestContext } from "@playwright/test";
import type { components } from "../../src/api/schema";
import { kubectl, readFixtures } from "./fixtures";
import {
  callAPI,
  openOverview,
  postgresCA,
  psql,
  signedIn,
  type SignedIn,
  shownSQL,
  snowflake,
  snowflakeAvailable,
  sourceLeftovers,
} from "./helpers";

// A Snowflake destination of customer A, added, watched, changed and
// deleted from the console's pages (CHA-97), into the Snowflake test account
// (README.md, Snowflake): the source streams from the Postgres on kind that
// stands in for a customer's database, the setup and cleanup SQL the pages
// show run as the account's admin would, and the destination's tables land.
// A table is resynced from its row's menu while the source keeps writing to
// it (CHA-99).

type Source = components["schemas"]["Source"];
type NewSource = components["schemas"]["NewSource"];

let fixtures: ReturnType<typeof readFixtures>;
// The source, and the destination's schema. The destination is named run,
// whose user, role and network policy, and RUN_ schema, the account tests'
// sweep drops should a run die (internal/snowflake/account_test.go).
let source: string;
let schema: string;
const destination = "run";
// The orders the test writes while it resyncs, apart from others'.
const firstOrder = 930001;
// The destination's ID, once it is created.
let id = "";

test.beforeAll(() => {
  fixtures = readFixtures();
  source = `lake-${fixtures.run}`;
  schema = `RUN_E2E_${fixtures.run.toUpperCase()}`;
});

test.afterAll(() => {
  const namespace = `customer-${fixtures.customers.a.id}`;
  for (const kind of [`snowflakedestination/${destination}`, `postgressource/${source}`]) {
    kubectl(["-n", namespace, "delete", kind, "--ignore-not-found", "--wait=false"]);
    kubectl(["-n", namespace, "wait", "--for=delete", kind, "--timeout=3m"]);
  }
  psql(sourceLeftovers(`changeport_${source.replaceAll("-", "_")}_`));
  psql(`DELETE FROM orders WHERE id >= ${String(firstOrder)};`);
  if (snowflakeAvailable) {
    const leftovers = id
      ? ["USER", "NETWORK POLICY", "ROLE"].map(
          (kind) => `DROP ${kind} IF EXISTS CHANGEPORT_RUN_${id.toUpperCase()};`,
        )
      : [];
    snowflake([...leftovers, `DROP SCHEMA IF EXISTS CHANGEPORT_TEST.${schema};`].join("\n"));
  }
});

/** An answer of the API, its body taken as a T. */
type Answer<T> = { status: number; body: T };

/** Asks the API for path until done says what it answers will do. */
async function until<T>(
  request: APIRequestContext,
  path: string,
  user: SignedIn,
  done: (body: T) => boolean,
  timeout: number,
): Promise<T> {
  let last: T | undefined;
  await expect
    .poll(
      async () => {
        const answer = await callAPI(request, "GET", path, user);
        last = answer.body as T;
        return answer.status === 200 && done(last);
      },
      { timeout, intervals: [2_000, 5_000] },
    )
    .toBe(true)
    .catch((error: unknown) => {
      throw new Error(`${path} answered ${JSON.stringify(last, null, 2)}`, { cause: error });
    });
  return last as T;
}

test("an admin delivers a source into Snowflake from the console, changes it and deletes it", async ({
  page,
  browser,
  request,
}) => {
  test.skip(!snowflakeAvailable, "The Snowflake test account is not available to this run.");
  test.setTimeout(25 * 60_000);
  const tables = [
    { schema: "public", name: "customers" },
    { schema: "public", name: "orders" },
  ];

  // A source, through the API as its wizard makes it.
  const admin = await signedIn(browser, fixtures.users.adminA);
  const role = (await callAPI(request, "POST", "/api/customer/sources/setup-sql", admin, {
    step: "role",
    name: source,
    provider: "generic",
  })) as Answer<{ id: string; password: string; sql: string }>;
  expect(role.status).toBe(200);
  psql(role.body.sql);
  const grants = (await callAPI(request, "POST", "/api/customer/sources/setup-sql", admin, {
    step: "tables",
    name: source,
    provider: "generic",
    id: role.body.id,
    tables,
  })) as Answer<{ sql: string }>;
  expect(grants.status).toBe(200);
  psql(grants.body.sql);
  const created = await callAPI(request, "POST", "/api/customer/sources", admin, {
    kind: "postgres",
    name: source,
    id: role.body.id,
    provider: "generic",
    connection: {
      host: "postgres.source-postgres.svc",
      port: 5432,
      database: "app",
      tlsMode: "verify-full",
      ca: postgresCA(),
      password: role.body.password,
    },
    tables,
    retentionMs: 3_600_000,
  } satisfies NewSource);
  expect(created.status, JSON.stringify(created.body)).toBe(201);
  await until<Source>(
    request,
    `/api/customer/sources/${source}`,
    admin,
    (s) => s.phase === "Streaming",
    10 * 60_000,
  );
  const options = (await callAPI(
    request,
    "GET",
    "/api/customer/destination-options",
    admin,
  )) as Answer<components["schemas"]["DestinationOptions"]>;
  // kind signs in from this machine's public address.
  expect(options.body.egressAddresses).toHaveLength(1);
  await admin.close();

  // A member learns what a destination is for, and adds none.
  const member = await (await browser.newContext()).newPage();
  await openOverview(member, fixtures.users.memberA);
  await member
    .getByRole("navigation", { name: "Console" })
    .getByRole("link", { name: "Destinations" })
    .click();
  const memberMain = member.getByRole("main");
  await expect(memberMain.getByText("There are no destinations yet.")).toBeVisible();
  await expect(memberMain.getByText("Ask an admin of your organization to add one.")).toBeVisible();
  await expect(memberMain.getByRole("link", { name: "Add destination" })).toHaveCount(0);

  // The admin adds one from the destinations page.
  await openOverview(page, fixtures.users.adminA);
  const main = page.getByRole("main");
  await page
    .getByRole("navigation", { name: "Console" })
    .getByRole("link", { name: "Destinations" })
    .click();
  await expect(main.getByRole("heading", { name: "Snowflake destinations" })).toBeVisible();
  await expect(
    main.getByText("A destination copies the tables of a Postgres source"),
  ).toBeVisible();
  await main.getByRole("link", { name: "Add destination" }).click();
  await expect(main.getByRole("heading", { name: "Add a Snowflake destination" })).toBeVisible();

  // 1. Connect, first with an account locator, which Snowflake keys do not
  // sign in with.
  await main.getByLabel("Destination name").fill("Run");
  await expect(
    main.getByText("Use lowercase letters, digits and dashes", { exact: false }),
  ).toBeVisible();
  await main.getByLabel("Destination name").fill(destination);
  await main.getByRole("combobox", { name: "Source" }).click();
  await page.getByRole("option", { name: source, exact: true }).click();
  await main.getByLabel("Account identifier").fill("xy12345.us-east-1");
  await main.getByLabel("Database").fill("changeport_test");
  await main.getByLabel("Schema").fill(schema);
  await main.getByLabel("Warehouse").fill("CHANGEPORT_TEST_WH");
  await main.getByRole("button", { name: "Continue" }).click();

  // 2. The tables, each with where it lands, and the pace.
  const picker = main.getByRole("list", { name: "Tables" });
  await expect(picker.getByRole("listitem")).toHaveCount(2);
  await expect(picker).toContainText("public.customersLands in CUSTOMERS");
  await expect(picker).toContainText("public.ordersLands in ORDERS");
  await main.getByRole("button", { name: "Choose all" }).click();
  await expect(main.getByText("2 tables chosen.")).toBeVisible();
  await main.getByLabel("About every minute").check();
  await main.getByRole("button", { name: "Create destination" }).click();
  // The locator sends the wizard back to the account, with what to do.
  await expect(
    main.getByText("an account locator, such as XY12345.us-east-1, does not work", {
      exact: false,
    }),
  ).toBeVisible();
  await main.getByLabel("Account identifier").fill(process.env.SNOWFLAKE_ACCOUNT ?? "");
  await main.getByRole("button", { name: "Continue" }).click();
  await expect(main.getByText("2 tables chosen.")).toBeVisible();
  await main.getByRole("button", { name: "Create destination" }).click();

  // 3. The setup SQL, with the destination's key and Changeport's address.
  await expect(main.getByRole("heading", { name: "Run the setup SQL" })).toBeVisible({
    timeout: 60_000,
  });
  const setup = await shownSQL(main);
  expect(setup).toContain(`ALLOWED_IP_LIST = ('${options.body.egressAddresses[0] ?? ""}')`);
  const user = /CREATE USER IF NOT EXISTS "(CHANGEPORT_RUN_[A-Z0-9]+)"/.exec(setup)?.[1] ?? "";
  expect(user).not.toBe("");
  id = user.slice("CHANGEPORT_RUN_".length).toLowerCase();

  // 4. Before the SQL runs, the checks fail and say why.
  await main.getByRole("button", { name: "I ran it" }).click();
  const checks = main.getByRole("list", { name: "Checks" });
  await expect(checks).toBeVisible({ timeout: 3 * 60_000 });
  await expect(checks.getByRole("img", { name: "Failed" }).first()).toBeVisible();
  await expect(main.getByRole("button", { name: "Continue" })).toHaveCount(0);

  // The admin runs the SQL, and checks again.
  snowflake(setup);
  // The test user reads the warehouse tables as the account's
  // administrators do, whose role the setup SQL grants the destination's.
  snowflake(`GRANT ROLE ${user} TO ROLE CHANGEPORT_TEST;`);
  await main.getByRole("button", { name: "Check again" }).click();
  await expect(main.getByRole("button", { name: "Continue" })).toBeVisible({ timeout: 3 * 60_000 });
  await expect(checks.getByRole("img", { name: "Passed" })).toHaveCount(8);

  // 5. Started, it leads to its page.
  await main.getByRole("button", { name: "Continue" }).click();
  await expect(main.getByRole("heading", { name: "Start" })).toBeVisible();
  await main.getByRole("link", { name: "Open destination" }).click();
  await expect(main.getByRole("heading", { name: "Tables" })).toBeVisible();

  // Each table lands, and its page says how far it is: rows merged, its
  // latest change and how far behind its source, which the sink's metrics
  // tell.
  for (const name of ["public.customers", "public.orders"]) {
    const row = main.getByRole("listitem", { name });
    await expect(row).toContainText("Merging", { timeout: 10 * 60_000 });
    await expect(row).not.toContainText("Rows merged0");
    await expect(row).toContainText(/Behind(Under a minute|\d+ minutes?)/, { timeout: 5 * 60_000 });
  }
  const customers = Number(psql("SELECT count(*) FROM customers"));
  expect(Number(snowflake(`SELECT COUNT(*) FROM CHANGEPORT_TEST.${schema}.CUSTOMERS;`))).toBe(
    customers,
  );

  // The list says the same, and so do the pages for the member, who changes
  // nothing.
  await member
    .getByRole("navigation", { name: "Console" })
    .getByRole("link", { name: "Destinations" })
    .click();
  await expect(memberMain.getByRole("row").filter({ hasText: destination })).toContainText(source);
  await memberMain.getByRole("link", { name: destination, exact: true }).click();
  await expect(memberMain.getByRole("listitem", { name: "public.orders" })).toContainText(
    "Merging",
  );
  for (const button of [
    "Change tables",
    "Pause",
    "Delete destination",
    "Actions for public.orders",
  ]) {
    await expect(memberMain.getByRole("button", { name: button })).toHaveCount(0);
  }
  await member.context().close();

  // The overview's data flow shows each table as a pipeline (CHA-101): in
  // words first, how far behind it is, and on the map from the source table
  // through its topic to its warehouse table, read across; its status link
  // leads to the table's row on the destination's page.
  await page.goto("/");
  const pipelines = main.getByRole("list", { name: "Pipelines" });
  const pipeline = pipelines.getByRole("listitem").filter({
    hasText: "orders table to ORDERS in Snowflake",
  });
  // Other tests' sources of the customer may push it past the first few,
  // as they come and go.
  const more = main.getByRole("button", { name: /^Show all \d+ pipelines$/ });
  await expect(async () => {
    if (!(await pipeline.isVisible()) && (await more.isVisible())) {
      await more.click();
    }
    await expect(pipeline).toBeVisible({ timeout: 1_000 });
  }).toPass({ timeout: 2 * 60_000 });
  await expect(pipeline).toContainText(/, (\d+ (seconds?|minutes?) behind|merging)/, {
    timeout: 2 * 60_000,
  });
  await expect(pipeline).toContainText(`topic ${source}.public.orders`);
  const map = main.getByRole("group", { name: "Topology map" });
  const boxes = await Promise.all(
    [
      map.getByTitle(new RegExp(`^orders table of Postgres source ${source}:`)),
      map.locator(`a[href$="/topics/${source}.public.orders"]`),
      map.locator(`a[href$="/destinations/${destination}#table-public.orders"]`),
    ].map(async (node) => {
      await expect(node).toBeVisible();
      return node.boundingBox();
    }),
  );
  const [table, topic, warehouse] = boxes.map((box) => box ?? { x: NaN, y: NaN });
  expect(table.x).toBeLessThan(topic.x);
  expect(topic.x).toBeLessThan(warehouse.x);
  expect(table.y).toBe(warehouse.y);
  await pipeline.getByRole("link", { name: "Table status" }).click();
  await expect(main.getByRole("listitem", { name: "public.orders" })).toHaveAttribute(
    "aria-current",
    "location",
  );

  // Paused, then resumed.
  await main.getByRole("button", { name: "Pause" }).click();
  await expect(main.getByRole("status").filter({ hasText: "Paused." })).toBeVisible();
  await main.getByRole("button", { name: "Resume" }).click();
  await expect(main.getByRole("button", { name: "Pause" })).toBeVisible();

  // Resynced from its row's menu, saying first what it does, while the
  // source keeps writing to it, the table ends with the source's rows.
  const orders = main.getByRole("listitem", { name: "public.orders" });
  await orders.getByRole("button", { name: "Actions for public.orders" }).click();
  await page.getByRole("menuitem", { name: "Resync table…" }).click();
  const resync = page.getByRole("dialog", { name: "Resync public.orders?" });
  await expect(resync).toContainText("The source copies the table again");
  await expect(resync).toContainText("The table itself stays, with its grants and policies");
  await resync.getByRole("button", { name: "Resync table" }).click();
  await expect(resync).toBeHidden();
  await expect(orders).toContainText(/Resync requested|Resyncing/);
  const customer = psql("SELECT min(id) FROM customers");
  psql(
    `INSERT INTO orders (id, customer_id, amount) SELECT g, ${customer}, g % 100 FROM generate_series(${String(firstOrder)}, ${String(firstOrder + 4)}) g;`,
  );
  psql(`UPDATE orders SET status = 'shipped' WHERE id = ${String(firstOrder)};`);
  psql(`DELETE FROM orders WHERE id = ${String(firstOrder + 1)};`);
  await expect(orders).toContainText("Resynced", { timeout: 15 * 60_000 });
  await expect(orders).toContainText("Merging");
  const live = `SELECT COUNT(*) FROM CHANGEPORT_TEST.${schema}.ORDERS WHERE NOT _CHANGEPORT_DELETED`;
  await expect
    .poll(() => snowflake(`${live};`), { timeout: 5 * 60_000, intervals: [5_000] })
    .toBe(psql("SELECT count(*) FROM orders"));
  expect(snowflake(`${live} AND ID = ${String(firstOrder)} AND STATUS = 'shipped';`)).toBe("1");

  // One table fewer, whose warehouse table stays.
  await main.getByRole("button", { name: "Change tables" }).click();
  const change = page.getByRole("dialog", { name: `Tables of ${destination}` });
  await change.getByRole("checkbox", { name: /public\.customers/ }).click();
  await change.getByRole("button", { name: "Remove 1 table" }).click();
  await expect(change).toBeHidden();
  await expect(main.getByRole("listitem", { name: "public.customers" })).toHaveCount(0);
  await expect(main.getByRole("listitem", { name: "public.orders" })).toBeVisible();

  // Deleted, with its name typed, it leaves the SQL that removes its user,
  // role, network policy and offsets, and its warehouse tables stay.
  await main.getByRole("button", { name: "Delete destination" }).click();
  const deletion = page.getByRole("dialog", { name: `Delete ${destination}?` });
  const confirm = deletion.getByRole("button", { name: "Delete destination" });
  await expect(confirm).toBeDisabled();
  await deletion.getByLabel(/to confirm/).fill(destination);
  await confirm.click();
  await expect(
    main.getByRole("heading", { name: "Remove what it left in your account" }),
  ).toBeVisible();
  const cleanup = await shownSQL(main);
  expect(cleanup).toContain(`DROP USER IF EXISTS "${user}";`);
  await expect
    .poll(
      () =>
        kubectl([
          "-n",
          `customer-${fixtures.customers.a.id}`,
          "get",
          "snowflakedestinations",
          "-o",
          "name",
        ]),
      {
        timeout: 2 * 60_000,
      },
    )
    .toBe("");
  snowflake(cleanup);
  expect(Number(snowflake(`SELECT COUNT(*) FROM CHANGEPORT_TEST.${schema}.CUSTOMERS;`))).toBe(
    customers,
  );
  expect(snowflake(`SHOW USERS LIKE '${user}';`)).toBe("");
  await main.getByRole("link", { name: "Back to destinations" }).click();
  await expect(main.getByText("There are no destinations yet.")).toBeVisible();
});
