import { readFileSync } from "node:fs";
import { expect, test, type Page } from "@playwright/test";
import { kubectl, readFixtures } from "./fixtures";
import {
  callAPI,
  connect,
  downloadClientProperties,
  expectNoSidewaysScroll,
  kafka,
  kafkaInBackground,
  openOverview,
  signedIn,
  stopKafkaTools,
} from "./helpers";

// A custom source of customer A (docs/custom-sources.md), added in the
// console with a topic that holds messages and one it creates on the way,
// written to with the client.properties it downloads, looked at by a member,
// its password rotated, its topics changed, and deleted, as its admin
// would; with every refusal the form shows on the way, whether it and
// another source write, and its pages looked at with a long name and many
// topics, narrow and dark; and with a change of the schema of the topic both
// write, which each one's page shows until it is acknowledged on one.

let fixtures: ReturnType<typeof readFixtures>;
let namespace: string;
let name: string;
// A source with a long name and many topics, for the pages' layout.
let wide: string;
let orders: string;
let refunds: string;
let state: string;
let keyed: string;
let many: string[];
let adminProperties: string;

test.beforeAll(() => {
  fixtures = readFixtures();
  namespace = `customer-${fixtures.customers.a.id}`;
  name = `app-${fixtures.run}`;
  wide = `${"warehouse-ingest-backfill-job".slice(0, 30)}-${fixtures.run}`.slice(0, 40);
  orders = `cs-orders-${fixtures.run}`;
  refunds = `cs-refunds-${fixtures.run}`;
  state = `cs-state-${fixtures.run}`;
  keyed = `cs-keyed-${fixtures.run}`;
  many = Array.from({ length: 12 }, (_, i) => `cs-events-${fixtures.run}-${String(i)}`);
});

/** Calls the schema registry itself, in its pod, which keeps no rules on its subjects. */
function registry(path: string, ...args: string[]): string {
  return kubectl([
    "-n",
    namespace,
    "exec",
    "deploy/changeport-registry",
    "--",
    "curl",
    "-sf",
    "-H",
    "Content-Type: application/vnd.schemaregistry.v1+json",
    `http://localhost:8080/apis/ccompat/v7${path}`,
    ...args,
  ]);
}

test.afterAll(() => {
  // The subjects go while a source keeps the registry up.
  for (const subject of [`${orders}-key`, `${orders}-value`, `${keyed}-key`]) {
    try {
      registry(`/subjects/${subject}`, "-X", "DELETE");
      registry(`/subjects/${subject}?permanent=true`, "-X", "DELETE");
    } catch {
      // It was never registered.
    }
  }
  kubectl([
    "-n",
    namespace,
    "delete",
    "customsource",
    name,
    wide,
    "--ignore-not-found",
    "--wait=false",
  ]);
  for (const source of [name, wide]) {
    kubectl(["-n", namespace, "wait", "--for=delete", `customsource/${source}`, "--timeout=3m"]);
  }
  for (const topic of [orders, refunds, state, keyed, ...many]) {
    try {
      kafka(fixtures.customers.a.id, adminProperties, "kafka-topics.sh", [
        ...connect(fixtures.customers.a.id),
        "--delete",
        "--if-exists",
        "--topic",
        topic,
      ]);
    } catch {
      // The test may not have got to create it.
    }
  }
});

/** The source page's status badge. */
function status(page: Page, text: string) {
  return page
    .getByRole("main")
    .locator("header [data-slot=badge]")
    .filter({ hasText: new RegExp(`^${text}$`) });
}

/** Switches dark mode on or off, from the help menu. */
async function darkMode(page: Page) {
  await page.getByRole("button", { name: "Help" }).click();
  await page.getByRole("menuitemcheckbox", { name: "Dark mode" }).click();
  await page.keyboard.press("Escape");
}

/** The checkbox of a topic in the topic picker. */
function topicBox(page: Page, topic: string) {
  return page
    .getByRole("list", { name: "Topics" })
    .getByRole("checkbox", { name: new RegExp(`^${topic}`) });
}

function createTopic(properties: string, topic: string, ...config: string[]) {
  const a = fixtures.customers.a.id;
  kafka(a, properties, "kafka-topics.sh", [
    ...connect(a),
    "--create",
    "--topic",
    topic,
    "--partitions",
    "1",
    ...config.flatMap((c) => ["--config", c]),
  ]);
}

function produce(properties: string, topic: string, lines: string): string {
  const a = fixtures.customers.a.id;
  return kafka(
    a,
    properties,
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
    lines,
  );
}

test("an admin adds a custom source, writes with it, changes it and deletes it", async ({
  page,
  browser,
  request,
}, testInfo) => {
  test.setTimeout(27 * 60_000);
  const a = fixtures.customers.a;
  /** Keeps a screenshot of the page, in the report and as a file. */
  const shot = async (title: string) => {
    const body = await page.screenshot({
      fullPage: true,
      path: testInfo.outputPath(`${title}.png`),
    });
    await testInfo.attach(title, { body, contentType: "image/png" });
  };
  await openOverview(page, fixtures.users.adminA);
  const main = page.getByRole("main");
  adminProperties = testInfo.outputPath("admin.properties");
  await downloadClientProperties(page, adminProperties);
  // A topic the customer wrote before the source, and one that is compacted.
  createTopic(adminProperties, orders);
  produce(adminProperties, orders, "before-1\nbefore-2\n");
  createTopic(adminProperties, state, "cleanup.policy=compact");
  createTopic(adminProperties, keyed);

  // The choice of kind, from the sources page.
  await page
    .getByRole("navigation", { name: "Console" })
    .getByRole("link", { name: "Sources" })
    .click();
  await expect(main.getByRole("heading", { name: "Sources", level: 1 })).toBeVisible();
  await main.getByRole("link", { name: "Add source" }).click();
  await expect(main.getByRole("heading", { name: "Add a source" })).toBeVisible();
  await main.getByRole("link", { name: /^Your own program/ }).click();
  await expect(main.getByRole("heading", { name: "Add a custom source" })).toBeVisible();

  // The form: the name says its user, and a compacted topic can't join.
  await main.getByLabel("Source name").fill(name);
  await expect(main.getByText(`Its Kafka user is source-${name}.`)).toBeVisible();
  await expect(topicBox(page, state)).toBeDisabled();
  await expect(
    main
      .getByRole("listitem")
      .filter({ hasText: state })
      .getByText("It is compacted, and a source's topics keep every message."),
  ).toBeVisible();
  await topicBox(page, orders).click();
  // A topic made on the way is chosen.
  await main.getByRole("button", { name: "Create topic" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Name").fill(refunds);
  await dialog.getByRole("button", { name: "Create topic" }).click();
  await expect(dialog).toBeHidden();
  await expect(topicBox(page, refunds)).toBeChecked();
  await expectNoSidewaysScroll(page);
  // Another test may just have given the customer its first source, whose
  // schema registry starts meanwhile: until then the console asks to try again.
  await expect(async () => {
    const answer = page.waitForResponse(
      (response) =>
        response.request().method() === "POST" && response.url().endsWith("/api/customer/sources"),
    );
    await main.getByRole("button", { name: "Add source" }).click();
    expect((await answer).status()).toBe(201);
  }).toPass({ timeout: 5 * 60_000, intervals: [10_000] });

  // Its page: Starting until its user's password is made, which the
  // download waits for, then almost ready until the schema registry knows
  // it, then waiting for its first write.
  await expect(main.getByRole("heading", { name, level: 1 })).toBeVisible();
  const download = main.getByRole("button", { name: "Download client.properties" });
  if (await status(page, "Starting").isVisible()) {
    await expect(download).toBeDisabled();
    await expect(main.getByText("Its password is being made.", { exact: false })).toBeVisible();
  }
  await expect(status(page, "Waiting")).toBeVisible({ timeout: 3 * 60_000 });
  await expect(main.getByRole("status").getByText(/^Waiting for its first write/)).toBeVisible();
  await expect(download).toBeEnabled({ timeout: 2 * 60_000 });
  await expect(main.getByText(`source-${name}`, { exact: true })).toBeVisible();
  const topics = main.getByRole("list", { name: "Topics" });
  await expect(
    topics.getByRole("listitem").filter({ hasText: orders }).getByText("Joined", { exact: true }),
  ).toBeVisible();
  await expect(
    topics
      .getByRole("listitem")
      .filter({ hasText: orders })
      .getByText(/what came before won.t land/),
  ).toBeVisible();
  await expect(
    topics
      .getByRole("listitem")
      .filter({ hasText: refunds })
      .getByText(/what came before/),
  ).toHaveCount(0);

  // The doc's producers, filled in for its user and the topic picked, which
  // hack/custom-source-examples-test.sh runs.
  const shell = main.getByRole("figure").filter({ hasText: "Shell" });
  await expect(shell).toContainText(`export KAFKA_USERNAME=source-${name}`);
  await expect(shell).toContainText(/export SCHEMA_REGISTRY_URL=https:\/\/registry\./);
  await expect(shell).toContainText(`export TOPIC=${orders}`);
  await main.getByRole("combobox", { name: "Topic" }).click();
  await page.getByRole("option", { name: refunds }).click();
  await expect(shell).toContainText(`export TOPIC=${refunds}`);
  await main.getByRole("tab", { name: "Java", exact: true }).click();
  await expect(main.getByText("io.confluent.kafka.serializers.KafkaAvroSerializer")).toBeVisible();
  await expectNoSidewaysScroll(page);
  await shot("custom source, 1280 px, light");

  // Its client.properties writes its topics, as its user: that it writes
  // no other topic, hack/custom-source-test.sh checks.
  const sourceProperties = testInfo.outputPath("source.properties");
  const downloading = page.waitForEvent("download");
  await download.click();
  expect((await downloading).suggestedFilename()).toBe("client.properties");
  await (await downloading).saveAs(sourceProperties);
  expect(readFileSync(sourceProperties, "utf8")).toContain(`username="source-${name}"`);
  produce(sourceProperties, orders, "from-the-source\n");
  expect(
    kafka(a.id, adminProperties, "kafka-console-consumer.sh", [
      ...connect(a.id).slice(0, 2),
      "--consumer.config",
      "/config/client.properties",
      "--topic",
      orders,
      "--from-beginning",
      "--max-messages",
      "3",
      "--timeout-ms",
      "30000",
    ]),
  ).toContain("from-the-source");

  // A name taken is refused, by the name.
  await page.goto(`/e/production/sources/new/custom`);
  await main.getByLabel("Source name").fill(name);
  await topicBox(page, keyed).click();
  await main.getByRole("button", { name: "Add source" }).click();
  await expect(main.getByText(`A custom source named ${name} exists.`)).toBeVisible();

  // A topic whose key has two versions is refused, with the reason.
  const key = (type: string) =>
    JSON.stringify({
      schema: JSON.stringify({ type: "record", name: "Key", fields: [{ name: "id", type }] }),
    });
  registry(`/subjects/${keyed}-key/versions`, "-X", "POST", "-d", key("long"));
  registry(`/subjects/${keyed}-key/versions`, "-X", "POST", "-d", key("string"));
  await page.goto(`/e/production/sources/${name}`);
  await main.getByRole("button", { name: "Change topics" }).click();
  await dialog
    .getByRole("list", { name: "Topics" })
    .getByRole("checkbox", { name: new RegExp(`^${keyed}`) })
    .click();
  await dialog.getByRole("button", { name: "Save topics" }).click();
  await expect(dialog.getByRole("alert")).toHaveText(
    `The key of topic ${keyed} has 2 schema versions, and a source's topic keeps one.`,
  );
  // It leaves a topic, which stays the customer's.
  await dialog
    .getByRole("list", { name: "Topics" })
    .getByRole("checkbox", { name: new RegExp(`^${keyed}`) })
    .click();
  await dialog
    .getByRole("list", { name: "Topics" })
    .getByRole("checkbox", { name: new RegExp(`^${refunds}`) })
    .click();
  await dialog.getByRole("button", { name: "Save topics" }).click();
  await expect(dialog).toBeHidden();
  await expect(topics.getByRole("listitem")).toHaveCount(1);

  // A member sees the source, and neither its credentials nor its buttons.
  const member = await (await browser.newContext()).newPage();
  await openOverview(member, fixtures.users.memberA);
  await member.goto(`/e/production/sources/${name}`);
  const memberMain = member.getByRole("main");
  await expect(memberMain.getByRole("heading", { name, level: 1 })).toBeVisible();
  await expect(memberMain.getByRole("list", { name: "Topics" }).getByText(orders)).toBeVisible();
  for (const button of [
    "Download client.properties",
    "Rotate password",
    "Change topics",
    "Delete source",
  ]) {
    await expect(memberMain.getByRole("button", { name: button })).toHaveCount(0);
  }
  await expect(
    memberMain.getByText("Ask an admin of your organization for the source's client.properties."),
  ).toBeVisible();
  await member.goto("/e/production/sources/new/custom");
  await expect(member.getByRole("heading", { name: "Admins only" })).toBeVisible();
  await member.context().close();

  // A new password, after the admin confirms the old one stops at once.
  await main.getByRole("button", { name: "Rotate password" }).click();
  await expect(dialog.getByText(/The old password stops working at once/)).toBeVisible();
  await dialog.getByRole("button", { name: "Rotate password" }).click();
  await expect(dialog).toBeHidden();
  await expect(download).toBeEnabled({ timeout: 3 * 60_000 });
  const rotated = testInfo.outputPath("rotated.properties");
  const downloadingAgain = page.waitForEvent("download");
  await download.click();
  await (await downloadingAgain).saveAs(rotated);
  const password = (file: string) => /password="([^"]+)"/.exec(readFileSync(file, "utf8"))?.[1];
  expect(password(rotated)).toBeTruthy();
  expect(password(rotated)).not.toBe(password(sourceProperties));

  // A long name and many topics, on the list and the page, wide and narrow,
  // light and dark.
  for (const topic of many) {
    createTopic(adminProperties, topic);
  }
  const admin = await signedIn(browser, fixtures.users.adminA);
  const created = await callAPI(request, "POST", "/api/customer/sources", admin, {
    kind: "custom",
    name: wide,
    topics: [...many, orders],
  });
  await admin.close();
  expect(created.status, JSON.stringify(created.body)).toBe(201);

  // Both sources write orders: this one's Java program reports its own
  // metrics, the long one's doesn't, as franz-go wouldn't. Each source
  // shows what its own user writes, from the brokers, and what its own
  // programs report.
  await page.goto(`/e/production/sources/${wide}`);
  await expect(download).toBeEnabled({ timeout: 3 * 60_000 });
  // The password is there before the schema registry knows the source.
  await expect(status(page, "Waiting")).toBeVisible({ timeout: 3 * 60_000 });
  const wideProperties = testInfo.outputPath("wide.properties");
  const downloadingWide = page.waitForEvent("download");
  await download.click();
  await (await downloadingWide).saveAs(wideProperties);
  const loader = `orders-loader-${fixtures.run}`;
  const quiet = `quiet-loader-${fixtures.run}`;
  const write = (properties: string, clientID: string, ...props: string[]) =>
    kafkaInBackground(a.id, properties, "kafka-producer-perf-test.sh", [
      "--topic",
      orders,
      "--num-records",
      "12000",
      "--throughput",
      "20",
      "--record-size",
      "100",
      "--producer.config",
      "/config/client.properties",
      "--producer-props",
      `bootstrap.servers=bootstrap.${a.id}.kafka.changeport.test:9094`,
      `client.id=${clientID}`,
      ...props,
    ]).catch(() => "");
  const writing = [
    write(rotated, loader),
    write(wideProperties, quiet, "enable.metrics.push=false"),
  ];
  try {
    await page.goto(`/e/production/sources/${name}`);
    await expect(status(page, "Writing")).toBeVisible({ timeout: 90_000 });
    await expect(
      main.getByRole("status").getByText(`as user source-${name}, over the last 2 minutes.`, {
        exact: false,
      }),
    ).toBeVisible();
    const clients = main.getByRole("list", { name: `Clients writing ${orders}` });
    // A rate the client reports, and its topic's, which take two of its pushes.
    await expect(
      clients.getByRole("listitem").filter({ hasText: loader }).locator("span").last(),
    ).toHaveText(/(?:^|, )(?:[1-9][\d.]*|0\.\d*[1-9]\d*) [KMG]?B\/s$/, { timeout: 3 * 60_000 });
    await expect(clients.locator("..")).not.toContainText("no records");
    await shot("custom source writing, 1280 px");
    await page.goto(`/e/production/sources/${wide}`);
    await expect(status(page, "Writing")).toBeVisible({ timeout: 90_000 });
    await expect(main.getByText(/so its status comes from the brokers alone/)).toBeVisible();
    await expect(main.getByRole("list", { name: /^Clients writing/ })).toHaveCount(0);
    await page.goto("/e/production/sources");
    await expect(
      main
        .getByRole("row")
        .filter({ hasText: name })
        .getByText(/^[\d.]+ [KMG]?B\/s$/),
    ).toBeVisible();

    // The map names the source a producer writes for, and leads to it.
    await page.goto("/e/production");
    const map = page.getByRole("group", { name: "Topology map" });
    const producer = map.getByTitle(new RegExp(`^${loader}, a program of custom source ${name}: `));
    await expect(producer).toBeVisible({ timeout: 2 * 60_000 });
    await expect(producer).toContainText(`Source ${name}`);
    await producer.click();
    await expect(main.getByRole("heading", { name, level: 1 })).toBeVisible();
  } finally {
    stopKafkaTools(loader);
    stopKafkaTools(quiet);
  }

  // Stopped, it is idle, since about when it stopped.
  await Promise.all(writing);
  await expect(status(page, "Idle")).toBeVisible({ timeout: 4 * 60_000 });
  await expect(
    main.getByRole("status").getByText(`Idle: nothing written as user source-${name} since`, {
      exact: false,
    }),
  ).toBeVisible();
  await page.goto("/e/production/sources");
  await expect(main.getByRole("link", { name: wide })).toBeVisible();
  await expect(main.getByRole("row").filter({ hasText: name }).getByText("Custom")).toBeVisible();
  await expectNoSidewaysScroll(page);
  await shot("sources, 1280 px");
  await page.goto(`/e/production/sources/${wide}`);
  await expect(main.getByRole("list", { name: "Topics" }).getByRole("listitem")).toHaveCount(
    many.length + 1,
  );
  await expectNoSidewaysScroll(page);
  await page.setViewportSize({ width: 390, height: 844 });
  await shot("long source, 390 px, light");
  // Dark mode, from the help menu, which the sidebar has at this width.
  await page.setViewportSize({ width: 1280, height: 900 });
  await darkMode(page);
  await expect(page.locator("html")).toHaveClass(/\bdark\b/);
  await shot("long source, 1280 px, dark");
  await page.setViewportSize({ width: 390, height: 844 });
  await shot("long source, 390 px, dark");
  await page.setViewportSize({ width: 1280, height: 900 });
  await darkMode(page);

  // The topic both write gets a schema, the baseline of what follows, and
  // then a decimal of another scale, which the registry's rules allow and
  // consumers misread. Both sources' pages show it, with the group that
  // reads the topic.
  const reader = `cs-reader-${fixtures.run}`;
  kafka(a.id, adminProperties, "kafka-consumer-groups.sh", [
    ...connect(a.id),
    "--group",
    reader,
    "--topic",
    orders,
    "--reset-offsets",
    "--to-earliest",
    "--execute",
  ]);
  const registerOrder = (scale: number) => {
    const price = { type: "bytes", logicalType: "decimal", precision: 12, scale };
    const fields = [{ name: "price", type: price }];
    registry(
      `/subjects/${orders}-value/versions`,
      "-X",
      "POST",
      "-d",
      JSON.stringify({ schema: JSON.stringify({ type: "record", name: "Order", fields }) }),
    );
  };
  const history = (path: string) =>
    kubectl([
      "-n",
      namespace,
      "get",
      "topicschemas",
      "-o",
      `jsonpath={.items[?(@.spec.topic=="${orders}")].status.${path}}`,
    ]);
  registerOrder(2);
  await expect
    .poll(() => history("schemaVersions.value"), { timeout: 2 * 60_000, intervals: [2000] })
    .toBe("1");
  registerOrder(4);
  await page.goto(`/e/production/sources/${name}`);
  const notices = main.getByRole("region", { name: `Schema changes of ${orders}` });
  await expect(notices.getByRole("listitem")).toHaveCount(1, { timeout: 3 * 60_000 });
  await expect(notices.getByText("Dangerous", { exact: true })).toBeVisible();
  await expect(notices).toContainText("Field price went from decimal(12,2) to decimal(12,4).");
  await expect(notices.getByRole("link", { name: reader, exact: true })).toBeVisible({
    timeout: 2 * 60_000,
  });
  await expectNoSidewaysScroll(page);
  await shot("schema change, 1280 px, light");
  await page.setViewportSize({ width: 390, height: 844 });
  await expectNoSidewaysScroll(page);
  await shot("schema change, 390 px, light");
  await page.setViewportSize({ width: 1280, height: 900 });

  // A member sees it too, and can't acknowledge it.
  const memberAgain = await (await browser.newContext()).newPage();
  await openOverview(memberAgain, fixtures.users.memberA);
  await memberAgain.goto(`/e/production/sources/${name}`);
  const memberNotices = memberAgain.getByRole("region", { name: `Schema changes of ${orders}` });
  await expect(memberNotices).toContainText(
    "An admin acknowledges them once the apps that read the topic handle them.",
  );
  await expect(memberNotices.getByRole("button", { name: "Acknowledge" })).toHaveCount(0);
  await memberAgain.context().close();

  // Acknowledged on one source's page, it is on the other's too, and stays
  // so.
  await page.goto(`/e/production/sources/${wide}`);
  await notices.getByRole("button", { name: "Acknowledge" }).click();
  await expect(notices).toHaveCount(0);
  await expect
    .poll(() => history("schemaChanges[0].acknowledgedBy"), { timeout: 2 * 60_000 })
    .toBe(fixtures.users.adminA.id);
  await page.goto(`/e/production/sources/${name}`);
  await expect(topics.getByRole("listitem").filter({ hasText: orders })).toBeVisible();
  await expect(notices).toHaveCount(0);

  // The topics show every source that writes them, and no source's topic
  // is deleted.
  await page.goto(`/e/production/topics/${orders}`);
  await expect(main.getByRole("link", { name: `Source ${name}` })).toBeVisible();

  // Deleting takes the source's name; its user goes, its topics stay.
  await page.goto(`/e/production/sources/${name}`);
  await main.getByRole("button", { name: "Delete source" }).click();
  await expect(
    dialog.getByText(`Its user source-${name} goes at once`, { exact: false }),
  ).toBeVisible();
  await dialog.getByLabel(/^Type/).fill(name);
  await dialog.getByRole("button", { name: "Delete source" }).click();
  await expect(dialog).toBeHidden();
  await expect(main.getByRole("heading", { name: `There is no source ${name}` })).toBeVisible({
    timeout: 3 * 60_000,
  });
  expect(kafka(a.id, adminProperties, "kafka-topics.sh", [...connect(a.id), "--list"])).toContain(
    orders,
  );
});
