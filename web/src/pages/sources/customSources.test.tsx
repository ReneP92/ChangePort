import { afterEach, describe, expect, mock, test } from "bun:test";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import {
  ApiError,
  type CustomSource,
  type NewCustomSource,
  type SourceOptions,
  type Topic,
} from "@/api/client";
import { testDocsUrl, withConfig } from "@/lib/withConfig";
import { CustomStatusBadge, ExamplesCard } from "@/pages/sources/CustomSourcePage";
import { CustomSourceFields, SourceKinds } from "@/pages/sources/NewCustomSource";

afterEach(cleanup);

const options: SourceOptions = {
  providers: [],
  egressAddresses: [],
  maxTables: 100,
  maxCustomTopics: 2,
  maxNameLength: 40,
  retentionPresets: [],
  defaultRetentionMs: 604800000,
};

const topic = (name: string, extra: Partial<Topic> = {}): Topic => ({
  name,
  partitions: 3,
  replicationFactor: 1,
  tiered: true,
  cleanupPolicy: "delete",
  sources: [],
  ...extra,
});

const topics = [
  topic("orders"),
  topic("payments", { sources: [{ name: "pos", kind: "custom" }] }),
  topic("shop.public.orders", { sources: [{ name: "shop", kind: "postgres" }] }),
  topic("customer-state", { cleanupPolicy: "compact" }),
];

function renderFields(
  extra: {
    error?: Error | null;
    onSubmit?: (source: NewCustomSource) => void;
    topics?: Topic[];
    created?: { name: string; cleanupPolicy: string };
  } = {},
) {
  render(
    <MemoryRouter>
      <CustomSourceFields
        options={options}
        topics={extra.topics ?? topics}
        pending={false}
        error={extra.error ?? null}
        cancel="/sources"
        createTopic={(onCreated) => (
          <button
            type="button"
            onClick={() => {
              onCreated(extra.created ?? { name: "refunds", cleanupPolicy: "delete" });
            }}
          >
            Create topic
          </button>
        )}
        onSubmit={extra.onSubmit ?? (() => undefined)}
      />
    </MemoryRouter>,
  );
}

const checkbox = (name: string) =>
  within(screen.getByRole("list", { name: "Topics" })).getByRole("checkbox", {
    name: new RegExp(`^${name.replaceAll(".", "\\.")}`),
  });

describe("SourceKinds", () => {
  test("leads to the Postgres wizard and the custom source form, in the environment", () => {
    render(
      <MemoryRouter>
        <SourceKinds path={(page) => `/e/prod${page}`} />
      </MemoryRouter>,
    );
    expect(screen.getByRole("link", { name: /^A Postgres database/ }).getAttribute("href")).toBe(
      "/e/prod/sources/new/postgres",
    );
    expect(screen.getByRole("link", { name: /^Your own program/ }).getAttribute("href")).toBe(
      "/e/prod/sources/new/custom",
    );
  });
});

describe("CustomSourceFields", () => {
  test("names the source's user, and refuses a name that is no name", () => {
    renderFields();
    const name = screen.getByLabelText("Source name");
    fireEvent.change(name, { target: { value: "shop-app" } });
    expect(screen.getByText("Its Kafka user is source-shop-app.")).toBeDefined();
    fireEvent.change(name, { target: { value: "Shop_App" } });
    expect(screen.getByText(/^Use lowercase letters, digits and dashes/)).toBeDefined();
    fireEvent.click(checkbox("orders"));
    expect(screen.getByRole("button", { name: "Add source" }).hasAttribute("disabled")).toBe(true);
  });

  test("leaves a Postgres source's topics and compacted ones out, with the reason", () => {
    renderFields();
    expect(checkbox("shop.public.orders").hasAttribute("disabled")).toBe(true);
    expect(
      screen.getByText("Postgres source shop writes it, and only that source does."),
    ).toBeDefined();
    expect(checkbox("customer-state").hasAttribute("disabled")).toBe(true);
    expect(checkbox("payments").hasAttribute("disabled")).toBe(false);
    expect(screen.getByText("Also written by pos")).toBeDefined();
  });

  test("adds the source with the topics chosen and created, up to the most it may write", () => {
    const onSubmit = mock((source: NewCustomSource) => source);
    renderFields({ onSubmit });
    fireEvent.change(screen.getByLabelText("Source name"), { target: { value: "shop-app" } });
    fireEvent.click(checkbox("orders"));
    fireEvent.click(screen.getByRole("button", { name: "Create topic" }));
    expect(checkbox("refunds").getAttribute("data-state")).toBe("checked");
    expect(screen.getByRole("status").textContent).toBe(
      "2 topics chosen. A source writes at most 2 topics.",
    );
    expect(checkbox("payments").hasAttribute("disabled")).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Add source" }));
    expect(onSubmit).toHaveBeenLastCalledWith({
      kind: "custom",
      name: "shop-app",
      topics: ["orders", "refunds"],
    });
  });

  test("chooses no compacted topic it creates, which could not join", () => {
    renderFields({ created: { name: "carts", cleanupPolicy: "compact" } });
    fireEvent.click(screen.getByRole("button", { name: "Create topic" }));
    expect(screen.getByRole("status").textContent).toBe("No topic chosen yet.");
  });

  test("takes Enter in the filter as no request to add the source", () => {
    const onSubmit = mock((source: NewCustomSource) => source);
    renderFields({
      onSubmit,
      topics: Array.from({ length: 9 }, (_, i) => topic(`events-${String(i)}`)),
    });
    fireEvent.change(screen.getByLabelText("Source name"), { target: { value: "shop-app" } });
    fireEvent.click(checkbox("events-1"));
    const filter = screen.getByLabelText("Filter topics");
    expect(fireEvent.keyDown(filter, { key: "Enter" })).toBe(false);
    expect(onSubmit).not.toHaveBeenCalled();
  });

  test("shows the API's problem by the field it is about", () => {
    renderFields({
      error: new ApiError(400, {
        status: 400,
        title: "Invalid source",
        detail: "The key of topic orders has 2 schema versions, and a source's topic keeps one.",
        field: "topics",
      }),
    });
    expect(screen.getByRole("alert").textContent).toBe(
      "The key of topic orders has 2 schema versions, and a source's topic keeps one.",
    );
  });
});

const source: CustomSource = {
  kind: "custom",
  name: "shop-app",
  id: "p4m7x1",
  user: "source-shop-app",
  topics: [],
  phase: "Ready",
  ready: true,
  reason: "Ready",
  message: "Writes 1 topic as user source-shop-app.",
  createdAt: "2026-12-16T09:00:00Z",
};

describe("ExamplesCard", () => {
  const shop = {
    ...source,
    topics: [
      { name: "orders", joined: true, heldData: false },
      { name: "refunds", joined: true, heldData: false },
    ],
  };
  const card = (extra: Partial<Parameters<typeof ExamplesCard>[0]> = {}) =>
    render(
      withConfig(
        <ExamplesCard
          source={shop}
          bootstrap="bootstrap.acme.kafka.changeport.io:9094"
          registryURL="https://registry.acme.kafka.changeport.io"
          admin
          {...extra}
        />,
      ),
    );

  test("fills the variables in for the source's user and first topic", () => {
    const { container } = card();
    const shell = container.querySelector("pre")?.textContent;
    expect(shell).toContain("export KAFKA_USERNAME=source-shop-app\n");
    expect(shell).toContain(
      "export SCHEMA_REGISTRY_URL=https://registry.acme.kafka.changeport.io\n",
    );
    expect(shell).toEndWith("export TOPIC=orders");
    expect(screen.getAllByRole("tab").map((tab) => tab.textContent)).toEqual([
      "Python",
      "Go",
      "JavaScript (Node.js)",
      "Java",
    ]);
    expect(screen.getByRole("combobox", { name: "Topic" })).toBeDefined();
    expect(
      screen.getByRole("link", { name: /^Read the custom sources guide/ }).getAttribute("href"),
    ).toBe(`${testDocsUrl}/custom-sources.html`);
  });

  test("warns that running one fixes the topic's key", () => {
    card();
    expect(screen.getByText(/a topic's key can't change afterwards/)).toBeDefined();
  });

  test("asks for no topic when the source writes one", () => {
    card({ source: { ...shop, topics: shop.topics.slice(0, 1) } });
    expect(screen.queryByRole("combobox")).toBeNull();
  });

  test("shows no half-filled commands before the cluster and its registry have addresses", () => {
    for (const missing of [{ bootstrap: undefined }, { registryURL: undefined }]) {
      const { container, unmount } = card(missing);
      expect(container.querySelector("pre")).toBeNull();
      expect(screen.getByText(/once the cluster and its schema registry are ready/)).toBeDefined();
      unmount();
    }
  });

  test("sends members to an admin for client.properties", () => {
    card({ admin: false });
    expect(screen.getByText(/which an admin of your organization can give you/)).toBeDefined();
  });
});

describe("CustomStatusBadge", () => {
  test("names what the source does or waits for", () => {
    const cases: [Partial<CustomSource>, string][] = [
      [{}, "Ready"],
      // Its topics just changed, which the controller has yet to see.
      [{ ready: false }, "Ready"],
      [{ ready: false, reason: "WaitingForUser", phase: "Pending" }, "Starting"],
      [{ ready: false, reason: "Pending", phase: "Pending" }, "Starting"],
      [{ ready: false, reason: "Starting", phase: "Pending" }, "Starting"],
      [{ ready: false, reason: "TopicRefused", phase: "Pending" }, "Topic refused"],
      [{ ready: false, reason: "RotatingPassword", phase: "Pending" }, "New password"],
      [{ ready: false, reason: "Unreachable", phase: "Pending" }, "Retrying"],
      [{ deleting: true, phase: "Deleting" }, "Being deleted"],
    ];
    for (const [change, want] of cases) {
      const { unmount } = render(<CustomStatusBadge source={{ ...source, ...change }} />);
      expect(screen.getByText(want)).toBeDefined();
      unmount();
    }
  });
});
