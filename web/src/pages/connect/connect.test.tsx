import { afterEach, describe, expect, test } from "bun:test";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter } from "react-router";
import type { Topic } from "@/api/client";
import { testDocsUrl, withConfig } from "@/lib/withConfig";
import { ReadingCard, WritersCard, WritingCard } from "@/pages/connect/ConnectPage";
import { NothingFlows } from "@/pages/overview/TopologyCard";

afterEach(cleanup);

const topic = (name: string, extra: Partial<Topic> = {}): Topic => ({
  name,
  partitions: 3,
  replicationFactor: 1,
  tiered: true,
  cleanupPolicy: "delete",
  sources: [],
  ...extra,
});
const own = [topic("clicks"), topic("settings", { cleanupPolicy: "compact" })];
const written = [
  topic("payments", { sources: [{ name: "pos", kind: "custom" }] }),
  topic("shop.public.orders", { sources: [{ name: "shop", kind: "postgres" }] }),
];
const credentials = { bootstrap: "bootstrap.acme.kafka.changeport.io:9094", username: "admin" };

const path = (page: string) => `/e/production${page}`;
const show = (card: ReactElement) => render(withConfig(<MemoryRouter>{card}</MemoryRouter>));
const link = (name: string | RegExp) => screen.getByRole("link", { name }).getAttribute("href");
const tabs = () => screen.getAllByRole("tab").map((tab) => tab.textContent);

describe("WritersCard", () => {
  test("sends an admin whose app writes to the form that adds a custom source", () => {
    show(<WritersCard path={path} admin />);
    expect(link("Add a custom source")).toBe("/e/production/sources/new/custom");
  });

  test("sends a member to the sources, and to their admin for one", () => {
    show(<WritersCard path={path} admin={false} />);
    expect(screen.queryByRole("link", { name: "Add a custom source" })).toBeNull();
    expect(link("See the sources")).toBe("/e/production/sources");
    expect(screen.getByText(/Ask an admin of your organization to add one/)).toBeDefined();
  });
});

describe("ReadingCard", () => {
  const registryURL = "https://registry.acme.kafka.changeport.io";
  /** The card, with the registry's address, unless one is given, undefined among them. */
  const card = (
    topics: Topic[] | undefined,
    options: { admin?: boolean; registry?: string | null | undefined } = {},
  ) =>
    show(
      <ReadingCard
        path={path}
        topics={topics}
        registryURL={"registry" in options ? options.registry : registryURL}
        credentials={credentials}
        admin={options.admin ?? true}
      />,
    );
  const blocks = (container: HTMLElement) =>
    [...container.querySelectorAll("pre")].map((pre) => pre.textContent);

  test("reads the first topic that no source writes, in every language", () => {
    const { container } = card([...written, ...own]);
    const [shell, , code] = blocks(container);
    expect(shell).toContain("export KAFKA_CLIENT_RACK=");
    expect(shell).not.toContain("SCHEMA_REGISTRY_URL");
    expect(shell).toEndWith("export TOPIC=clicks");
    expect(code).toContain("consumer.subscribe");
    expect(code).not.toContain("Producer");
    expect(tabs()).toEqual(["Python", "Go", "JavaScript (Node.js)", "Java", "Command line"]);
    expect(link(/^Read the connection guide/)).toBe(`${testDocsUrl}/connecting.html`);
  });

  test("decodes a source's topic with the registry's schemas, and says who writes it", () => {
    const { container } = card(written);
    const [shell, install, code] = blocks(container);
    expect(shell).toEndWith(`export SCHEMA_REGISTRY_URL=${registryURL}\nexport TOPIC=payments`);
    expect(install).toBe('pip install "confluent-kafka[avro]"');
    expect(code).toContain("AvroDeserializer(registry)");
    expect(tabs()).toEqual(["Python", "Go", "JavaScript (Node.js)", "Java"]);
    expect(screen.getByText(/Custom source pos writes it, in Avro/)).toBeDefined();
    expect(link(/^What a message holds/)).toBe(
      `${testDocsUrl}/reading-sources.html#what-a-message-holds`,
    );
    expect(link(/^Read about your sources' topics/)).toBe(`${testDocsUrl}/reading-sources.html`);
  });

  test("names the sources of a topic several write, and a Postgres source as one", () => {
    const shared = topic("payments", {
      sources: [
        { name: "pos", kind: "custom" },
        { name: "till", kind: "custom" },
        { name: "web", kind: "custom" },
      ],
    });
    card([shared]);
    expect(screen.getByText(/Sources pos, till and web write it/)).toBeDefined();
    cleanup();
    card(written.slice(1));
    expect(screen.getByText(/Postgres source shop writes it/)).toBeDefined();
  });

  test("waits for the registry's address before it shows a source's examples", () => {
    const { container } = card(written, { registry: undefined });
    expect(container.querySelector("pre")).toBeNull();
    expect(screen.queryByText(/once your schema registry is ready/)).toBeNull();
    cleanup();
    card(written, { registry: null });
    expect(screen.getByText(/once your schema registry is ready/)).toBeDefined();
  });

  test("names a placeholder until there is a topic", () => {
    const { container } = card([]);
    expect(container.querySelector("pre")?.textContent).toEndWith("export TOPIC=my-topic");
    expect(screen.queryByRole("combobox")).toBeNull();
    expect(screen.getByRole("link", { name: "Create one on the overview" })).toBeDefined();
    cleanup();
    card([], { admin: false });
    expect(screen.getByText(/Ask an admin of your organization to create one/)).toBeDefined();
  });

  test("says nothing of the cluster's topics when they can't be loaded", () => {
    const { container } = card(undefined);
    expect(container.textContent).not.toContain("until this cluster has a topic");
    expect(screen.queryByRole("link", { name: "Create one on the overview" })).toBeNull();
    expect(tabs()).toContain("Python");
  });
});

describe("WritingCard", () => {
  test("keeps its examples folded away, and picks no topic to write to", () => {
    const { container } = show(
      <WritingCard topics={[...own, ...written]} credentials={credentials} />,
    );
    expect(container.querySelector("pre")).toBeNull();
    expect(screen.getByText(/formats other than Avro/)).toBeDefined();
    fireEvent.click(screen.getByRole("button", { name: "Show examples" }));
    const [shell, , code] = [...container.querySelectorAll("pre")].map((pre) => pre.textContent);
    expect(shell).not.toContain("KAFKA_CLIENT_RACK");
    expect(shell).toEndWith("export TOPIC=my-topic");
    expect(code).toContain("producer.produce");
    expect(screen.getByRole("combobox", { name: "Topic" }).textContent).toBe("Pick a topic");
    expect(tabs()).toEqual(["Python", "Go", "JavaScript (Node.js)", "Java"]);
  });

  test("says what its placeholder is when no topic takes a message", () => {
    const { container } = show(<WritingCard topics={written} credentials={credentials} />);
    fireEvent.click(screen.getByRole("button", { name: "Show examples" }));
    expect(container.querySelector("pre")?.textContent).toEndWith("export TOPIC=my-topic");
    expect(screen.getByText(/until this cluster has a topic that no source writes/)).toBeDefined();
  });
});

describe("the empty data flow map", () => {
  test("sends an app that writes to the sources, and one that reads to Connect", () => {
    show(<NothingFlows path={path} admin />);
    expect(link("add a source")).toBe("/e/production/sources/new");
    expect(link("connect it")).toBe("/e/production/connect");
    cleanup();
    show(<NothingFlows path={path} admin={false} />);
    expect(link("see the sources")).toBe("/e/production/sources");
  });
});
