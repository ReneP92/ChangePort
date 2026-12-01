import { expect, test, type APIRequestContext } from "@playwright/test";
import type { components } from "../../src/api/schema";
import { kubectl, readFixtures } from "./fixtures";
import {
  callAPI,
  postgresCA,
  psql,
  signedIn,
  type SignedIn,
  snowflake,
  snowflakeAvailable,
  sourceLeftovers,
} from "./helpers";

// A Snowflake destination of customer A, made and run through the console's
// API as the pages will (#227), into the Snowflake test account (README.md,
// Snowflake): the source streams from the Postgres on kind that stands in
// for a customer's database, the setup and cleanup SQL the API gives run as
// the account's admin would, and the destination's tables land.

type Destination = components["schemas"]["Destination"];
type Source = components["schemas"]["Source"];
type Problem = components["schemas"]["Problem"];

let fixtures: ReturnType<typeof readFixtures>;
// The source, and the destination's schema. The destination is named run,
// whose user, role and network policy, and RUN_ schema, the account tests'
// sweep drops should a run die (internal/snowflake/account_test.go).
let source: string;
let schema: string;
const destination = "run";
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

test("an admin delivers a source into Snowflake through the API, changes it and deletes it", async ({
  browser,
  request,
}) => {
  test.skip(!snowflakeAvailable, "The Snowflake test account is not available to this run.");
  test.setTimeout(25 * 60_000);
  const tables = [
    { schema: "public", name: "customers" },
    { schema: "public", name: "orders" },
  ];
  // Signed in for the whole test, each call with a fresh token.
  const admin = await signedIn(browser, fixtures.users.adminA);
  const member = await signedIn(browser, fixtures.users.memberA);

  // A source, through the API as its wizard makes it.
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
  });
  expect(created.status, JSON.stringify(created.body)).toBe(201);
  await until<Source>(
    request,
    `/api/customer/sources/${source}`,
    admin,
    (s) => s.phase === "Streaming",
    10 * 60_000,
  );

  // A member sees the options and where each table would land, but adds no
  // destination.
  const options = (await callAPI(
    request,
    "GET",
    "/api/customer/destination-options",
    member,
  )) as Answer<components["schemas"]["DestinationOptions"]>;
  expect(options.status).toBe(200);
  expect(options.body.paces.map((p) => p.intervalSeconds)).toContain(60);
  // kind signs in from this machine's public address.
  expect(options.body.egressAddresses).toHaveLength(1);
  const picker = (await callAPI(
    request,
    "GET",
    `/api/customer/destination-tables?source=${source}`,
    member,
  )) as Answer<components["schemas"]["DestinationTableList"]>;
  expect(picker.body.tables).toEqual([
    { schema: "public", name: "customers", warehouseTable: "CUSTOMERS", available: true },
    { schema: "public", name: "orders", warehouseTable: "ORDERS", available: true },
  ]);
  const newDestination = {
    name: destination,
    source,
    account: process.env.SNOWFLAKE_ACCOUNT,
    database: "changeport_test",
    schema,
    warehouse: "CHANGEPORT_TEST_WH",
    tables,
    intervalSeconds: 60,
  };
  expect(
    (await callAPI(request, "POST", "/api/customer/destinations", member, newDestination)).status,
  ).toBe(403);

  // The admin's mistakes are refused with what to do.
  const locator = (await callAPI(request, "POST", "/api/customer/destinations", admin, {
    ...newDestination,
    account: "xy12345.us-east-1",
  })) as Answer<Problem>;
  expect(locator.status).toBe(400);
  expect(locator.body.field).toBe("account");
  expect(locator.body.detail).toContain(
    "an account locator, such as XY12345.us-east-1, does not work",
  );

  // Created, the destination comes with the SQL that lets it in.
  const made = (await callAPI(
    request,
    "POST",
    "/api/customer/destinations",
    admin,
    newDestination,
  )) as Answer<Destination>;
  expect(made.status, JSON.stringify(made.body)).toBe(201);
  id = made.body.id;
  expect(made.body.database).toBe("CHANGEPORT_TEST");
  expect(made.body.user).toBe(`CHANGEPORT_RUN_${id.toUpperCase()}`);
  const path = `/api/customer/destinations/${destination}`;
  // The answer waits a few seconds for the key; should it come later, the
  // destination has it then.
  const withKey =
    made.body.setup === undefined
      ? await until<Destination>(request, path, admin, (d) => d.setup !== undefined, 60_000)
      : made.body;
  const setup = withKey.setup?.sql ?? "";
  expect(setup).toContain(`ALLOWED_IP_LIST = ('${options.body.egressAddresses[0]}')`);
  expect(setup).toContain(`RSA_PUBLIC_KEY = '${withKey.publicKey ?? ""}'`);

  // Before the SQL runs, the checks fail and say why.
  const failing = await until<Destination>(
    request,
    path,
    admin,
    (d) => !d.checking && d.checks !== undefined,
    3 * 60_000,
  );
  expect(failing.checks?.ok).toBe(false);
  expect(failing.ready).toBe(false);
  expect(failing.checks?.results.find((r) => r.status === "fail")?.message).toBeTruthy();

  // The admin runs the SQL, and has the checks run again.
  snowflake(setup);
  // The test user reads the warehouse tables as the account's
  // administrators do, whose role the setup SQL grants the destination's.
  snowflake(`GRANT ROLE ${made.body.role} TO ROLE CHANGEPORT_TEST;`);
  expect((await callAPI(request, "POST", `${path}/checks`, member)).status).toBe(403);
  const asked = (await callAPI(request, "POST", `${path}/checks`, admin)) as Answer<Destination>;
  expect(asked.status).toBe(202);
  expect(asked.body.checking).toBe(true);
  const passed = await until<Destination>(request, path, admin, (d) => !d.checking, 3 * 60_000);
  expect(passed.checks?.results.filter((r) => r.status !== "pass")).toEqual([]);
  expect(passed.checks?.ok).toBe(true);

  // Each table lands, and the API says how far it is, to members too.
  const landed = await until<Destination>(
    request,
    path,
    member,
    (d) => d.tables.every((t) => t.state === "Merging" && t.rowsMerged > 0),
    10 * 60_000,
  );
  expect(landed.ready).toBe(true);
  expect(landed.phase).toBe("Merging");
  const customers = Number(psql("SELECT count(*) FROM customers"));
  expect(Number(snowflake(`SELECT COUNT(*) FROM CHANGEPORT_TEST.${schema}.CUSTOMERS;`))).toBe(
    customers,
  );
  expect((await callAPI(request, "PATCH", path, member, { state: "Stopped" })).status).toBe(403);

  // Paused, then resumed with one table fewer, whose warehouse table stays.
  const stopped = (await callAPI(request, "PATCH", path, admin, {
    state: "Stopped",
  })) as Answer<Destination>;
  expect(stopped.status).toBe(200);
  await until<Destination>(request, path, admin, (d) => d.phase === "Stopped", 2 * 60_000);
  const resumed = (await callAPI(request, "PATCH", path, admin, {
    state: "Running",
    tables: [{ schema: "public", name: "orders" }],
  })) as Answer<Destination>;
  expect(resumed.status).toBe(200);
  expect(resumed.body.tables.map((t) => t.name)).toEqual(["orders"]);
  await until<Destination>(
    request,
    path,
    admin,
    (d) => d.ready && d.tables.length === 1,
    3 * 60_000,
  );

  // Deleted, with its name typed, it leaves the SQL that removes its user,
  // role, network policy and offsets, and its warehouse tables stay.
  expect((await callAPI(request, "DELETE", `${path}?confirm=lake`, admin)).status).toBe(400);
  const deleted = (await callAPI(
    request,
    "DELETE",
    `${path}?confirm=${destination}`,
    admin,
  )) as Answer<components["schemas"]["DestinationDeleted"]>;
  expect(deleted.status).toBe(200);
  expect(deleted.body.cleanup.sql).toContain(`DROP USER IF EXISTS "${made.body.user}";`);
  await expect
    .poll(async () => (await callAPI(request, "GET", path, admin)).status, { timeout: 2 * 60_000 })
    .toBe(404);
  snowflake(deleted.body.cleanup.sql);
  expect(Number(snowflake(`SELECT COUNT(*) FROM CHANGEPORT_TEST.${schema}.CUSTOMERS;`))).toBe(
    customers,
  );
  expect(snowflake(`SHOW USERS LIKE '${made.body.user}';`)).toBe("");
  await Promise.all([admin.close(), member.close()]);
});
