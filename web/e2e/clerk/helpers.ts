import { execFileSync, spawn } from "node:child_process";
import path from "node:path";
import { clerk } from "@clerk/testing/playwright";
import {
  expect,
  test,
  type APIRequestContext,
  type Browser,
  type Locator,
  type Page,
} from "@playwright/test";
import { env, kubectl, skipWelcome, type UserFixture } from "./fixtures";

/** A user signed in, in a browser context of their own. */
export interface SignedIn {
  /** A session token as the web app sends it, fresh: one lasts a minute. */
  token(): Promise<string>;
  close(): Promise<void>;
}

/**
 * Signs in on the console's home as the user with this email address. Clerk's
 * script doesn't recover when its first request fails, as during an outage of
 * a moment (a 502), and clerk.signIn would then wait for it for good, so the
 * page loads again until the script is ready.
 */
export async function signInAs(page: Page, emailAddress: string): Promise<void> {
  await expect(async () => {
    await page.goto("/");
    await page.waitForFunction(
      () => (globalThis as unknown as { Clerk?: { loaded: boolean } }).Clerk?.loaded,
      undefined,
      { timeout: 20_000 },
    );
  }).toPass({ timeout: 3 * 60_000 });
  await clerk.signIn({ page, emailAddress });
}

/** Signs user in, in a browser context of their own, which stays open. */
export async function signedIn(browser: Browser, user: UserFixture): Promise<SignedIn> {
  const context = await browser.newContext();
  const page = await context.newPage();
  await skipWelcome(page);
  await signInAs(page, user.email);
  await page.goto("/");
  // The app has loaded the session once it shows the signed-in sidebar.
  await expect(page.getByRole("button", { name: "Workspace menu" })).toBeVisible();
  return {
    async token() {
      const token = await page.evaluate(async () => {
        const window = globalThis as unknown as {
          Clerk: { session: { getToken(): Promise<string | null> } | null };
        };
        return (await window.Clerk.session?.getToken()) ?? null;
      });
      if (!token) {
        throw new Error(`${user.email} has no session token`);
      }
      return token;
    },
    close: () => context.close(),
  };
}

/**
 * Signs user in, in a browser context of their own, and returns their session
 * token as the web app sends it, which lasts a minute.
 */
export async function sessionToken(browser: Browser, user: UserFixture): Promise<string> {
  const session = await signedIn(browser, user);
  try {
    return await session.token();
  } finally {
    await session.close();
  }
}

/**
 * Calls the console's API as a user, with their token or a fresh one of
 * theirs, returning the status and the body.
 */
export async function callAPI(
  request: APIRequestContext,
  method: "GET" | "POST" | "PATCH" | "DELETE",
  path: string,
  user: string | SignedIn,
  body?: unknown,
): Promise<{ status: number; body: unknown }> {
  const token = typeof user === "string" ? user : await user.token();
  const response = await request.fetch(path, {
    method,
    headers: { Authorization: `Bearer ${token}` },
    data: body,
  });
  const text = await response.text();
  return { status: response.status(), body: text ? (JSON.parse(text) as unknown) : {} };
}

/**
 * Runs SQL on the Snowflake test account as its test user (cmd/snowflakesql,
 * README.md, Snowflake), each statement ending with a semicolon at the end
 * of a line, and returns the last one's rows.
 */
export function snowflake(sql: string): string {
  return execFileSync("go", ["run", "./cmd/snowflakesql", "-step", "run"], {
    cwd: path.join(import.meta.dirname, "..", "..", ".."),
    input: sql,
    encoding: "utf8",
    stdio: ["pipe", "pipe", "inherit"],
  }).trim();
}

/** Whether the Snowflake test account is available to this run. */
export const snowflakeAvailable = [
  "SNOWFLAKE_ACCOUNT",
  "SNOWFLAKE_TEST_USER",
  "SNOWFLAKE_TEST_PRIVATE_KEY",
].every((name) => !!process.env[name]);

/** Signs user in and opens the overview of their ready cluster. */
export async function openOverview(page: Page, user: UserFixture): Promise<void> {
  await skipWelcome(page);
  await signInAs(page, user.email);
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Health", exact: true })).toBeVisible({
    timeout: 20_000,
  });
}

/**
 * Opens a page of environment's from the sidebar, its overview unless named:
 * its section unfolds, when it isn't already, and lists the pages of its
 * cluster.
 */
export async function openEnvironment(
  page: Page,
  environment: string,
  name = "Overview",
): Promise<void> {
  const nav = page.getByRole("navigation", { name: "Console" });
  const pages = nav.getByRole("list", { name: environment, exact: true });
  // The current environment's section unfolds on its own once the
  // environments load, so its state is read only once its button shows:
  // clicking it then would fold it.
  const section = nav.getByRole("button", { name: new RegExp(`^${environment}\\b`) });
  await expect(section).toBeVisible();
  if ((await section.getAttribute("aria-expanded")) !== "true") {
    await section.click();
  }
  await pages.getByRole("link", { name, exact: true }).click();
}

/**
 * The menu of the user's organization, at the top of the sidebar, which
 * leads to the organization's pages, the user's profile and signing out.
 */
export async function openWorkspaceMenu(page: Page): Promise<Locator> {
  await page.getByRole("button", { name: "Workspace menu" }).click();
  const menu = page.getByRole("menu");
  await expect(menu).toBeVisible();
  return menu;
}

/**
 * The card of the page with a heading, such as the overview's Topics: the
 * getting started guide repeats some of the cards' buttons.
 */
export function card(page: Page, heading: string): Locator {
  return page
    .getByRole("main")
    .locator('[data-slot="card"]')
    .filter({ has: page.getByRole("heading", { name: heading, exact: true }) });
}

/**
 * Downloads the admin user's client.properties into path from the Connect
 * page of the environment shown, and goes back to the page it was on, as
 * the browser's Back does: within the app, without loading it, and Clerk,
 * again.
 */
export async function downloadClientProperties(page: Page, path: string): Promise<void> {
  const back = page.url();
  const environment = /^\/e\/([^/]+)/.exec(new URL(back).pathname)?.[1] ?? "production";
  await openEnvironment(page, environment, "Connect");
  const downloading = page.waitForEvent("download");
  await card(page, "Connection")
    .getByRole("button", { name: "Download client.properties" })
    .click();
  await (await downloading).saveAs(path);
  await page.goBack();
  await expect(page).toHaveURL(back);
}

/**
 * Runs a Kafka tool as a customer's own client from the kind network, with a
 * client.properties (hack/kafka-with.sh), and returns its output.
 */
export function kafka(
  customerID: string,
  properties: string,
  tool: string,
  args: string[],
  input?: string,
): string {
  const root = path.join(import.meta.dirname, "..", "..", "..");
  return execFileSync(
    path.join(root, "hack", "kafka-with.sh"),
    [customerID, properties, tool, ...args],
    {
      cwd: root,
      env: { ...process.env, KUBE_CONTEXT: env("KUBE_CONTEXT") },
      input,
      encoding: "utf8",
      timeout: 120_000,
    },
  );
}

/**
 * Writes a custom source's topic as its program would, with its
 * client.properties (hack/custom-writer.sh), from commands a line each,
 * and returns what it printed: the partition and offset of each message.
 */
export function customWriter(
  customerID: string,
  properties: string,
  topic: string,
  commands: string,
): string {
  const root = path.join(import.meta.dirname, "..", "..", "..");
  return execFileSync(
    path.join(root, "hack", "custom-writer.sh"),
    [customerID, properties, topic],
    {
      cwd: root,
      env: { ...process.env, KUBE_CONTEXT: env("KUBE_CONTEXT") },
      input: commands,
      encoding: "utf8",
      timeout: 180_000,
    },
  );
}

/**
 * Stops the Kafka tools running in the background (kafkaInBackground) whose
 * command line contains text, such as a consumer group's name.
 */
export function stopKafkaTools(text: string): void {
  const running = execFileSync("docker", ["ps", "--no-trunc", "--format", "{{.ID}} {{.Command}}"], {
    encoding: "utf8",
  });
  const ids = running
    .split("\n")
    .filter((line) => line.includes(text))
    .map((line) => line.split(" ")[0] ?? "")
    .filter((id) => id !== "");
  if (ids.length > 0) {
    execFileSync("docker", ["kill", ...ids], { stdio: "ignore" });
  }
}

/** The command-line arguments that connect a Kafka tool to a customer's cluster. */
export function connect(customerID: string): string[] {
  return [
    "--bootstrap-server",
    `bootstrap.${customerID}.kafka.changeport.test:9094`,
    "--command-config",
    "/config/client.properties",
  ];
}

/**
 * Starts a Kafka tool like kafka, in the background, and returns its output
 * once it exits, or rejects when it fails.
 */
export function kafkaInBackground(
  customerID: string,
  properties: string,
  tool: string,
  args: string[],
): Promise<string> {
  const root = path.join(import.meta.dirname, "..", "..", "..");
  return new Promise((resolve, reject) => {
    const child = spawn(
      path.join(root, "hack", "kafka-with.sh"),
      [customerID, properties, tool, ...args],
      {
        cwd: root,
        env: { ...process.env, KUBE_CONTEXT: env("KUBE_CONTEXT") },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let output = "";
    child.stdout.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.stderr.on("data", (chunk: Buffer) => (output += chunk.toString()));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) {
        resolve(output);
      } else {
        reject(new Error(`${tool} exited with ${String(code)}:\n${output}`));
      }
    });
  });
}

/**
 * Checks that a table fits its card at the page's width, without scrolling
 * sideways: long names wrap rather than push its numbers out of view.
 */
export async function expectFits(table: Locator): Promise<void> {
  // Until the numbers the page loads after its rows have settled.
  await expect
    .poll(
      () =>
        table.locator("xpath=..").evaluate((e) => {
          const box = e as unknown as { scrollWidth: number; clientWidth: number };
          return box.scrollWidth - box.clientWidth;
        }),
      { message: "the table scrolls sideways" },
    )
    .toBe(0);
}

/** Checks that the page fits a phone's width, without scrolling sideways. */
export async function expectNoSidewaysScroll(page: Page): Promise<void> {
  const size = page.viewportSize();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect
    .poll(
      () =>
        page.evaluate(
          () =>
            (globalThis as unknown as { document: { documentElement: { scrollWidth: number } } })
              .document.documentElement.scrollWidth,
        ),
      {
        message: "the page is wider than a phone",
      },
    )
    .toBeLessThanOrEqual(390);
  if (size) {
    await page.setViewportSize(size);
  }
}

/**
 * Runs SQL on the Postgres on kind that stands in for a customer's database
 * (deploy/base/source-postgres), as its owner, and returns the rows.
 */
export function psql(sql: string): string {
  return kubectl(
    [
      "-n",
      "source-postgres",
      "exec",
      "-i",
      "deploy/postgres",
      "--",
      "psql",
      "-U",
      "postgres",
      "-d",
      "app",
      "-v",
      "ON_ERROR_STOP=1",
      "-qtA",
    ],
    sql,
  ).trim();
}

/** The CA that signs the stand-in database's certificate. */
export function postgresCA(): string {
  return Buffer.from(
    kubectl([
      "-n",
      "source-postgres",
      "get",
      "secret",
      "postgres-tls",
      "-o",
      "jsonpath={.data.ca\\.crt}",
    ]),
    "base64",
  ).toString();
}

/** The SQL a step of the console shows, as the customer copies it. */
export async function shownSQL(scope: Locator): Promise<string> {
  const code = scope.locator("pre code");
  await expect(code).toBeVisible();
  return (await code.textContent()) ?? "";
}

/**
 * The SQL that removes what sources left in the stand-in database: the
 * slots no connector reads, the publications and the roles whose names
 * start with prefix, such as changeport_shop_k3x9q2.
 */
export function sourceLeftovers(prefix: string): string {
  return `DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT slot_name FROM pg_replication_slots WHERE starts_with(slot_name, '${prefix}') AND NOT active LOOP
    PERFORM pg_drop_replication_slot(r.slot_name);
  END LOOP;
  FOR r IN SELECT pubname FROM pg_publication WHERE starts_with(pubname, '${prefix}') LOOP
    EXECUTE format('DROP PUBLICATION %I', r.pubname);
  END LOOP;
  FOR r IN SELECT rolname FROM pg_roles WHERE starts_with(rolname, '${prefix}') LOOP
    EXECUTE format('DROP OWNED BY %I', r.rolname);
    EXECUTE format('DROP ROLE %I', r.rolname);
  END LOOP;
END $$;`;
}

/**
 * Waits until a Postgres source streams, as its page shows it. When it does
 * not, it attaches what tells why to the test: the source's status and its
 * Connect worker's log.
 */
export async function expectStreaming(
  page: Page,
  customerID: string,
  source: string,
  timeout: number,
): Promise<void> {
  try {
    await expect(
      page
        .getByRole("main")
        .locator("header [data-slot=badge]")
        .filter({ hasText: /^Streaming$/ }),
    ).toBeVisible({ timeout });
  } catch (error) {
    const namespace = `customer-${customerID}`;
    const read = (args: string[]) => {
      try {
        return kubectl(["-n", namespace, ...args]);
      } catch (failure) {
        return String(failure);
      }
    };
    await test.info().attach("source.yaml", {
      body: read(["get", "postgressource", source, "-o", "yaml"]),
      contentType: "text/yaml",
    });
    await test.info().attach("connect.log", {
      body: read(["logs", "changeport-connect-connect-0", "--tail=2000"]),
      contentType: "text/plain",
    });
    throw error;
  }
}
