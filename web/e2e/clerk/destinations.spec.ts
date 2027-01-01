import { expect, test, type APIRequestContext } from "@playwright/test";
import type { components } from "../../src/api/schema";
import { kubectl, readFixtures } from "./fixtures";
import {
  callAPI,
  card,
  connect,
  customWriter,
  downloadClientProperties,
  kafka,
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
// A row deleted by hand in Snowflake shows when a table's rows are checked
// (CHA-142), and the table is resynced from there while the source keeps
// writing to it (CHA-99). A custom source's topic lands too, added from the source's
// page, and stops at a message that breaks the rules until it is skipped
// (CHA-113).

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
// The custom source, its topic, and its destination, named so that the
// sweep finds what a dead run leaves, with its schema and ID.
let custom: string;
let topic: string;
const topicsDestination = "run-topics";
let topicsSchema: string;
let topicsID = "";
// The customer's own client.properties, which makes and deletes the topic.
let adminProperties = "";

test.beforeAll(() => {
  fixtures = readFixtures();
  source = `lake-${fixtures.run}`;
  schema = `RUN_E2E_${fixtures.run.toUpperCase()}`;
  custom = `lake-app-${fixtures.run}`;
  topic = `lake.events-${fixtures.run}`;
  topicsSchema = `RUN_E2E_${fixtures.run.toUpperCase()}_TOPICS`;
});

test.afterAll(() => {
  const a = fixtures.customers.a.id;
  const namespace = `customer-${a}`;
  for (const kind of [
    `snowflakedestination/${destination}`,
    `snowflakedestination/${topicsDestination}`,
    `postgressource/${source}`,
  ]) {
    kubectl(["-n", namespace, "delete", kind, "--ignore-not-found", "--wait=false"]);
    kubectl(["-n", namespace, "wait", "--for=delete", kind, "--timeout=3m"]);
  }
  // The subjects go while the source keeps the registry up.
  for (const subject of [`${topic}-key`, `${topic}-value`]) {
    for (const query of ["", "?permanent=true"]) {
      try {
        kubectl([
          "-n",
          namespace,
          "exec",
          "deploy/changeport-registry",
          "--",
          "curl",
          "-sf",
          "-X",
          "DELETE",
          `http://localhost:8080/apis/ccompat/v7/subjects/${subject}${query}`,
        ]);
      } catch {
        // It was never registered.
      }
    }
  }
  kubectl([
    "-n",
    namespace,
    "delete",
    `customsource/${custom}`,
    "--ignore-not-found",
    "--wait=false",
  ]);
  kubectl(["-n", namespace, "wait", "--for=delete", `customsource/${custom}`, "--timeout=3m"]);
  if (adminProperties) {
    kafka(a, adminProperties, "kafka-topics.sh", [
      ...connect(a),
      "--delete",
      "--if-exists",
      "--topic",
      topic,
    ]);
  }
  psql(sourceLeftovers(`changeport_${source.replaceAll("-", "_")}_`));
  psql(`DELETE FROM orders WHERE id >= ${String(firstOrder)};`);
  if (snowflakeAvailable) {
    const leftovers = [
      ...(id ? [`CHANGEPORT_RUN_${id.toUpperCase()}`] : []),
      ...(topicsID ? [`CHANGEPORT_RUN_TOPICS_${topicsID.toUpperCase()}`] : []),
    ].flatMap((name) =>
      ["USER", "NETWORK POLICY", "ROLE"].map((kind) => `DROP ${kind} IF EXISTS ${name};`),
    );
    snowflake(
      [
        ...leftovers,
        `DROP SCHEMA IF EXISTS CHANGEPORT_TEST.${schema};`,
        `DROP SCHEMA IF EXISTS CHANGEPORT_TEST.${topicsSchema};`,
      ].join("\n"),
    );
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

/**
 * Waits up to timeout for what the page shows of a change just made, and
 * logs how long that took, which docs/snowflake.md gives.
 */
async function timed(what: string, timeout: number, shows: (timeout: number) => Promise<void>) {
  const start = Date.now();
  await shows(timeout);
  console.log(`${what}: ${((Date.now() - start) / 1000).toFixed(1)} s`);
}

test("an admin delivers a source into Snowflake from the console, changes it and deletes it", async ({
  page,
  browser,
  request,
}) => {
  test.skip(!snowflakeAvailable, "The Snowflake test account is not available to this run.");
  test.setTimeout(30 * 60_000);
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
  await page.getByRole("option", { name: `${source} Postgres`, exact: true }).click();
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
  await main.getByRole("radio", { name: "Streaming" }).check();
  await expect(
    main.getByText("Snowflake keeps no earlier versions", { exact: false }),
  ).toBeVisible();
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
  // latest change and whether it has every change of its source, which is
  // measured every 15 seconds.
  for (const name of ["public.customers", "public.orders"]) {
    const row = main.getByRole("listitem", { name });
    await expect(row).toContainText("Merging", { timeout: 10 * 60_000 });
    await expect(row).not.toContainText("Rows merged0");
    await expect(row).toContainText("StatusUp to date", { timeout: 5 * 60_000 });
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
  // words first, whether it has everything, and on the map from the source table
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
  await expect(pipeline).toContainText(/, (up to date|(about [\d,]+|1) changes? waiting)/, {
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

  // Catching up every 15 minutes, a table whose source changed says within a
  // minute that a change waits and when it lands, and one whose source did
  // not still has everything (CHA-122).
  const pace = main.getByRole("combobox", { name: "Tables catch up" });
  await pace.click();
  await page.getByRole("option", { name: "Every 15 minutes" }).click();
  await expect(pace).toContainText("Every 15 minutes");
  // The sink catches every table up as it leaves streaming, which would land
  // the change below at once.
  await page.waitForResponse(
    async (response) => {
      if (!response.ok() || !response.url().endsWith(`/api/customer/destinations/${destination}`)) {
        return false;
      }
      const { tables } = (await response.json()) as {
        tables: { delivery?: { nextCatchUpAt?: string } }[];
      };
      const next = tables[0]?.delivery?.nextCatchUpAt;
      return next !== undefined && Date.parse(next) - Date.now() > 10 * 60_000;
    },
    { timeout: 3 * 60_000 },
  );
  const ordersRow = main.getByRole("listitem", { name: "public.orders" });
  const customersRow = main.getByRole("listitem", { name: "public.customers" });
  await expect(ordersRow).toContainText("StatusUp to date", { timeout: 2 * 60_000 });
  const buyer = psql("SELECT min(id) FROM customers");
  psql(
    `INSERT INTO orders (id, customer_id, amount) VALUES (${String(firstOrder + 10)}, ${buyer}, 1);`,
  );
  await timed("A waiting change shows after", 60_000, (timeout) =>
    expect(ordersRow).toContainText("Status1 change waiting", { timeout }),
  );
  await expect(ordersRow).toContainText(/Next catch-up in \d+ (minutes?|seconds?)/);
  await expect(customersRow).toContainText("StatusUp to date");

  // A source that can no longer read its database says within a minute that
  // changes may be missing, for each of its tables, until it reads again.
  const sourceRole = `changeport_${source.replaceAll("-", "_")}_${role.body.id}`;
  psql(
    `ALTER ROLE "${sourceRole}" NOREPLICATION; SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${sourceRole}' AND active_pid IS NOT NULL;`,
  );
  psql(`UPDATE orders SET status = 'paid' WHERE id = ${String(firstOrder + 10)};`);
  await timed("A source that stopped reading shows after", 60_000, async (timeout) => {
    await expect(customersRow).toContainText("Can't confirm: the source hasn't read", { timeout });
  });
  await expect(ordersRow).toContainText("Can't confirm: the source hasn't read");
  psql(`ALTER ROLE "${sourceRole}" REPLICATION;`);
  await timed("A source that reads again shows after", 120_000, (timeout) =>
    expect(customersRow).toContainText("StatusUp to date", { timeout }),
  );
  // One measurement tells of both tables, so the one with changes that the
  // source has just read never passes for up to date.
  await expect(ordersRow).toContainText(/StatusAbout \d+ changes waiting/, { timeout: 1_000 });
  // Back to streaming, which it asks about first, a change lands within a
  // minute (CHA-141).
  await pace.click();
  await page.getByRole("option", { name: "Streaming" }).click();
  const toStreaming = page.getByRole("dialog", { name: `Switch ${destination} to streaming?` });
  await toStreaming.getByRole("button", { name: "Switch to streaming" }).click();
  await expect(toStreaming).toBeHidden();
  await expect(pace).toContainText("Streaming");
  await expect(ordersRow).toContainText("StatusUp to date", { timeout: 5 * 60_000 });
  psql(`UPDATE orders SET status = 'sent' WHERE id = ${String(firstOrder + 10)};`);
  await timed("A change lands after", 60_000, (timeout) =>
    expect
      .poll(
        () =>
          snowflake(
            `SELECT STATUS FROM CHANGEPORT_TEST.${schema}.ORDERS WHERE ID = ${String(firstOrder + 10)};`,
          ),
        { timeout, intervals: [2_000] },
      )
      .toBe("sent"),
  );
  await expect(ordersRow).toContainText("StatusUp to date", { timeout: 60_000 });

  // Paused, then resumed.
  await main.getByRole("button", { name: "Pause" }).click();
  await expect(main.getByRole("status").filter({ hasText: "Paused." })).toBeVisible();
  await main.getByRole("button", { name: "Resume" }).click();
  await expect(main.getByRole("button", { name: "Pause" })).toBeVisible();

  // Each table's rows were counted once its copy landed (CHA-142). Checked
  // from its row's menu after a row was deleted by hand, the table says how
  // many are missing, and leads to where, the saved copy and the resync.
  const orders = main.getByRole("listitem", { name: "public.orders" });
  for (const row of [orders, customersRow]) {
    await expect(row).toContainText(/Row counts[\d,]+ rows in both · checked /, {
      timeout: 5 * 60_000,
    });
  }
  snowflake(`DELETE FROM CHANGEPORT_TEST.${schema}.ORDERS WHERE ID = ${String(firstOrder + 10)};`);
  await orders.getByRole("button", { name: "Actions for public.orders" }).click();
  await expect(page.getByRole("menuitem", { name: "Resync table…" })).toBeVisible();
  await page.getByRole("menuitem", { name: "Check row counts now" }).click();
  await timed("A missing row shows after", 3 * 60_000, (timeout) =>
    expect(orders).toContainText("1 row missing in Snowflake · checked today", { timeout }),
  );
  await orders.getByRole("button", { name: "What differs" }).click();
  await expect(
    orders
      .getByRole("list", { name: "Where the counts differ, by primary key" })
      .getByRole("listitem"),
  ).toHaveCount(1);
  await expect(orders).toContainText("_CHANGEPORT_COUNTED_");

  // Resynced from there, saying first what it does, while the source keeps
  // writing to it, the table ends with the source's rows.
  await orders.getByRole("button", { name: "Resync table" }).click();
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
  await expect(orders).toContainText(/Row counts[\d,]+ rows in both · checked /, {
    timeout: 3 * 60_000,
  });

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

test("an admin lands a custom source's topic in Snowflake from its page, and skips a message that stops it", async ({
  page,
  browser,
  request,
}, testInfo) => {
  test.skip(!snowflakeAvailable, "The Snowflake test account is not available to this run.");
  test.setTimeout(25 * 60_000);
  const a = fixtures.customers.a.id;
  const main = page.getByRole("main");
  const warehouseTable = topic.toUpperCase().replaceAll(/[.-]/g, "_");
  const live = `SELECT COUNT(*) FROM CHANGEPORT_TEST.${topicsSchema}.${warehouseTable} WHERE NOT _CHANGEPORT_DELETED`;

  // A topic of three partitions, with what the customer wrote before it
  // joined a custom source, which never lands.
  await openOverview(page, fixtures.users.adminA);
  adminProperties = testInfo.outputPath("admin.properties");
  await downloadClientProperties(page, adminProperties);
  kafka(a, adminProperties, "kafka-topics.sh", [
    ...connect(a),
    "--create",
    "--topic",
    topic,
    "--partitions",
    "3",
  ]);
  kafka(
    a,
    adminProperties,
    "kafka-console-producer.sh",
    [
      ...connect(a).slice(0, 2),
      "--producer.config",
      "/config/client.properties",
      "--topic",
      topic,
      "--producer-property",
      "max.block.ms=15000",
    ],
    "before-1\nbefore-2\n",
  );
  const admin = await signedIn(browser, fixtures.users.adminA);
  const created = await callAPI(request, "POST", "/api/customer/sources", admin, {
    kind: "custom",
    name: custom,
    topics: [topic],
  });
  await admin.close();
  expect(created.status, JSON.stringify(created.body)).toBe(201);

  // Its program writes keyed Avro messages as its user.
  await page.goto(`/e/production/sources/${custom}`);
  const download = main.getByRole("button", { name: "Download client.properties" });
  await expect(download).toBeEnabled({ timeout: 3 * 60_000 });
  await expect(main.getByRole("status").getByText(/^Waiting for its first write/)).toBeVisible({
    timeout: 3 * 60_000,
  });
  const sourceProperties = testInfo.outputPath("source.properties");
  const downloading = page.waitForEvent("download");
  await download.click();
  await (await downloading).saveAs(sourceProperties);
  const upserts = (from: number, to: number) =>
    Array.from(
      { length: to - from + 1 },
      (_, i) => `upsert ${String(from + i)} ${String((from + i) * 10)}`,
    ).join("\n");
  customWriter(a, sourceProperties, topic, `${upserts(1, 20)}\ndelete 5\n`);

  // The admin adds a destination from the source's page, which picks the
  // source, and its topics.
  const destinations = card(page, "Snowflake destinations");
  await expect(destinations).toContainText("No destination lands its topics yet.");
  await destinations.getByRole("link", { name: "Add a Snowflake destination" }).click();
  await expect(main.getByRole("heading", { name: "Add a Snowflake destination" })).toBeVisible();
  await expect(main.getByRole("combobox", { name: "Source" })).toContainText(custom);
  await main.getByLabel("Destination name").fill(topicsDestination);
  await main.getByLabel("Account identifier").fill(process.env.SNOWFLAKE_ACCOUNT ?? "");
  await main.getByLabel("Database").fill("changeport_test");
  await main.getByLabel("Schema").fill(topicsSchema);
  await main.getByLabel("Warehouse").fill("CHANGEPORT_TEST_WH");
  await main.getByRole("button", { name: "Continue" }).click();
  await expect(main.getByRole("heading", { name: "Choose topics" })).toBeVisible();
  await expect(
    main.getByText("Messages written before it joined don't land.", { exact: false }),
  ).toBeVisible();
  const picker = main.getByRole("list", { name: "Topics" });
  await expect(picker.getByRole("listitem")).toHaveCount(1);
  await expect(picker).toContainText(`${topic}Lands in ${warehouseTable}`);
  await main.getByRole("button", { name: "Choose all" }).click();
  await expect(main.getByText("1 topic chosen.")).toBeVisible();
  await main.getByRole("radio", { name: "Streaming" }).check();
  await main.getByRole("button", { name: "Create destination" }).click();

  // The setup SQL, run as the account's admin would; then the checks pass.
  await expect(main.getByRole("heading", { name: "Run the setup SQL" })).toBeVisible({
    timeout: 60_000,
  });
  const setup = await shownSQL(main);
  const user =
    /CREATE USER IF NOT EXISTS "(CHANGEPORT_RUN_TOPICS_[A-Z0-9]+)"/.exec(setup)?.[1] ?? "";
  expect(user).not.toBe("");
  topicsID = user.slice("CHANGEPORT_RUN_TOPICS_".length).toLowerCase();
  snowflake(setup);
  snowflake(`GRANT ROLE ${user} TO ROLE CHANGEPORT_TEST;`);
  await main.getByRole("button", { name: "I ran it" }).click();
  await expect(main.getByRole("button", { name: "Continue" })).toBeVisible({ timeout: 3 * 60_000 });
  await main.getByRole("button", { name: "Continue" }).click();
  await main.getByRole("link", { name: "Open destination" }).click();

  // The topic lands what came after it joined: every row but the deleted one.
  const row = main.getByRole("listitem", { name: topic });
  await expect(row).toContainText("Merging", { timeout: 10 * 60_000 });
  await expect
    .poll(() => snowflake(`${live};`), { timeout: 5 * 60_000, intervals: [5_000] })
    .toBe("19");

  // A message whose key is not Avro stops the table at it, the source's
  // page says so too, and skipping it resumes the table.
  const [partition = "", offset = ""] = customWriter(a, sourceProperties, topic, "raw 1\n")
    .trim()
    .split(" ");
  customWriter(a, sourceProperties, topic, "upsert 21 210\n");
  await expect(row).toContainText("Stopped", { timeout: 5 * 60_000 });
  await expect(row).toContainText(
    `partition ${partition}, offset ${offset} has a key that is not Avro`,
  );
  await page.goto(`/e/production/sources/${custom}`);
  await expect(destinations).toContainText(`Topic ${topic} stopped.`);
  await destinations.getByRole("link", { name: "the destination's page" }).click();
  await expect(row).toHaveAttribute("aria-current", "location");
  await row.getByRole("button", { name: "Skip this message" }).click();
  const skip = page.getByRole("dialog", { name: "Skip this message?" });
  await expect(skip).toContainText(`Partition ${partition}, offset ${offset} of topic ${topic}.`);
  await skip.getByRole("button", { name: "Skip message" }).click();
  await expect(skip).toBeHidden();
  await expect(row).toContainText("Merging", { timeout: 5 * 60_000 });
  await expect
    .poll(() => snowflake(`${live};`), { timeout: 5 * 60_000, intervals: [5_000] })
    .toBe("20");

  // A resync reads the topic again from where it joined, past the skip.
  await row.getByRole("button", { name: `Actions for ${topic}` }).click();
  await page.getByRole("menuitem", { name: "Resync table…" }).click();
  const resync = page.getByRole("dialog", { name: `Resync ${topic}?` });
  await expect(resync).toContainText("A fresh copy reads the topic again");
  await resync.getByRole("button", { name: "Resync table" }).click();
  await expect(resync).toBeHidden();
  await expect(row).toContainText("Resynced", { timeout: 10 * 60_000 });
  await expect(row).toContainText("Merging");
  expect(snowflake(`${live};`)).toBe("20");

  // Deleted, it leaves the SQL that removes what it made.
  await main.getByRole("button", { name: "Delete destination" }).click();
  const deletion = page.getByRole("dialog", { name: `Delete ${topicsDestination}?` });
  await deletion.getByLabel(/to confirm/).fill(topicsDestination);
  await deletion.getByRole("button", { name: "Delete destination" }).click();
  await expect(
    main.getByRole("heading", { name: "Remove what it left in your account" }),
  ).toBeVisible();
  const cleanup = await shownSQL(main);
  await expect
    .poll(
      () =>
        kubectl([
          "-n",
          `customer-${a}`,
          "get",
          `snowflakedestination/${topicsDestination}`,
          "--ignore-not-found",
          "-o",
          "name",
        ]),
      { timeout: 2 * 60_000 },
    )
    .toBe("");
  snowflake(cleanup);
  expect(snowflake(`SHOW USERS LIKE '${user}';`)).toBe("");
});
