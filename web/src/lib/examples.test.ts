import { describe, expect, test } from "bun:test";
import type { Topic } from "@/api/client";
import examples from "@/lib/connecting-examples.json";
import customSourceExamples from "@/lib/custom-source-examples.json";
import {
  exampleEnvironment,
  extractExamples,
  readingEnvironment,
  startersFirst,
  writableTopics,
  type Example,
} from "@/lib/examples";
import readingSourcesExamples from "@/lib/reading-sources-examples.json";

const doc = (name: string) =>
  Bun.file(new URL(`../../../site/content/docs/${name}`, import.meta.url)).text();
const guide = await doc("connecting.md");
const customSources = await doc("custom-sources.md");
const readingSources = await doc("reading-sources.md");

describe("the connection guide's examples", () => {
  test("are those of site/content/docs/connecting.md; bun run generate updates them", () => {
    expect(examples).toEqual({
      reading: extractExamples(guide, "Reading a topic"),
      writing: extractExamples(guide, "Writing to a topic"),
    });
  });

  test("cover every client the guide shows, with how to install it", () => {
    const languages = [
      ["Java", "java", undefined],
      ["Python", "python", "pip install confluent-kafka"],
      [
        "Go",
        "go",
        "go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram",
      ],
      ["Node.js", "js", "npm install @confluentinc/kafka-javascript"],
    ];
    const shown = (programs: Example[]) => programs.map((e) => [e.language, e.syntax, e.install]);
    expect(shown(examples.reading)).toEqual([...languages, ["Command line", "bash", undefined]]);
    expect(shown(examples.writing)).toEqual(languages);
    for (const example of [...examples.reading, ...examples.writing]) {
      expect(example.code.length).toBeGreaterThan(0);
      expect(example.code.endsWith("\n")).toBe(false);
    }
  });

  test("read only the variables the console sets for them", () => {
    const connection = { bootstrap: "b", username: "u", topic: "t" };
    for (const [programs, environment] of [
      [examples.reading, readingEnvironment(connection)],
      [examples.writing, exampleEnvironment(connection)],
    ] as const) {
      const set = [...environment.matchAll(/^export (\w+)=/gm)].map((match) => match[1]);
      for (const { code } of programs) {
        const read = [...code.matchAll(/\b(?:KAFKA_[A-Z_]+|TOPIC)\b/g)].map((match) => match[0]);
        expect(read).toContain("TOPIC");
        expect(read.filter((name) => !set.includes(name))).toEqual([]);
      }
    }
  });

  test("take the first code block of each language under their heading only", () => {
    const markdown = [
      "## Settings",
      "### Not an example",
      "```bash",
      "echo settings",
      "```",
      "## Examples",
      "### Ruby",
      "With rdkafka",
      "(`gem install rdkafka`).",
      "```ruby",
      "puts 1",
      "",
      "```",
      "```ruby",
      "puts 2",
      "```",
      "## If you cannot connect",
      "```bash",
      "echo help",
      "```",
    ].join("\n");
    expect(extractExamples(markdown, "Examples")).toEqual([
      { language: "Ruby", syntax: "ruby", install: "gem install rdkafka", code: "puts 1" },
    ]);
  });
});

describe("the custom sources doc's examples", () => {
  test("are those of site/content/docs/custom-sources.md; bun run generate updates them", () => {
    expect(customSourceExamples).toEqual(extractExamples(customSources, "Examples"));
  });

  test("cover four languages, with how to install each client", () => {
    expect(
      customSourceExamples.map((e) => [
        e.language,
        e.syntax,
        "install" in e ? e.install : undefined,
      ]),
    ).toEqual([
      // Its dependency is in a comment at the top of its code.
      ["Java", "java", undefined],
      ["Python", "python", 'pip install "confluent-kafka[avro]"'],
      [
        "Go",
        "go",
        "go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram github.com/twmb/franz-go/pkg/sr github.com/twmb/avro",
      ],
      ["Node.js", "js", "npm install @confluentinc/kafka-javascript @confluentinc/schemaregistry"],
    ]);
  });
});

describe("the examples that read a source's topic", () => {
  test("are those of site/content/docs/reading-sources.md; bun run generate updates them", () => {
    expect(readingSourcesExamples).toEqual(extractExamples(readingSources, "Examples"));
  });

  test("cover four languages, with how to install each client", () => {
    expect(
      readingSourcesExamples.map((e) => [
        e.language,
        e.syntax,
        "install" in e ? e.install : undefined,
      ]),
    ).toEqual([
      // Its dependency is in a comment at the top of its code.
      ["Java", "java", undefined],
      ["Python", "python", 'pip install "confluent-kafka[avro]"'],
      [
        "Go",
        "go",
        "go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram github.com/twmb/franz-go/pkg/sr github.com/twmb/avro",
      ],
      [
        "Node.js",
        "js",
        "npm install @confluentinc/kafka-javascript @confluentinc/schemaregistry avsc@5",
      ],
    ]);
  });

  test("read only the variables the console sets for them, the registry's address among them", () => {
    const environment = readingEnvironment(
      { bootstrap: "b", username: "u", topic: "t" },
      "https://registry.acme.kafka.changeport.io",
    );
    expect(environment).toContain(
      "export SCHEMA_REGISTRY_URL=https://registry.acme.kafka.changeport.io\nexport TOPIC=t",
    );
    const set = [...environment.matchAll(/^export (\w+)=/gm)].map((match) => match[1]);
    for (const { code } of readingSourcesExamples) {
      const read = [...code.matchAll(/\b(?:KAFKA_[A-Z_]+|SCHEMA_REGISTRY_URL|TOPIC)\b/g)].map(
        (match) => match[0],
      );
      expect(read).toContain("SCHEMA_REGISTRY_URL");
      expect(read.filter((name) => !set.includes(name))).toEqual([]);
    }
  });
});

describe("writableTopics", () => {
  test("leaves out the topics sources write, which take no message from the general credentials", () => {
    const topic = (name: string, sources: Topic["sources"] = []): Topic => ({
      name,
      partitions: 3,
      replicationFactor: 1,
      tiered: true,
      cleanupPolicy: "delete",
      sources,
    });
    expect(
      writableTopics([
        topic("payments", [{ name: "pos", kind: "custom" }]),
        topic("clicks"),
        topic("shop.public.orders", [{ name: "shop", kind: "postgres" }]),
      ]).map((t) => t.name),
    ).toEqual(["clicks"]);
  });
});

describe("startersFirst", () => {
  test("keeps every example, with Python, Go and JavaScript in front", () => {
    expect(startersFirst(customSourceExamples).map((e) => e.language)).toEqual([
      "Python",
      "Go",
      "Node.js",
      "Java",
    ]);
  });
});

describe("readingEnvironment", () => {
  test("sets what the examples read, with the password from client.properties", () => {
    expect(
      readingEnvironment({
        bootstrap: "bootstrap.acme.kafka.changeport.io:9094",
        username: "admin",
        topic: "orders",
      }),
    ).toBe(
      [
        "export KAFKA_BOOTSTRAP=bootstrap.acme.kafka.changeport.io:9094",
        "export KAFKA_USERNAME=admin",
        `export KAFKA_PASSWORD="$(sed -n 's/.*password="\\([^"]*\\)".*/\\1/p' client.properties)"`,
        "# On AWS, the ID of the availability zone your app runs in, such as use1-az1",
        'export KAFKA_CLIENT_RACK=""',
        "export TOPIC=orders",
      ].join("\n"),
    );
  });
});
