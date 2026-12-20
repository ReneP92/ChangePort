import { describe, expect, test } from "bun:test";
import examples from "@/lib/connecting-examples.json";
import customSourceExamples from "@/lib/custom-source-examples.json";
import { extractExamples, startersFirst } from "@/lib/examples";

const doc = (name: string) =>
  Bun.file(new URL(`../../../site/content/docs/${name}`, import.meta.url)).text();
const guide = await doc("connecting.md");
const customSources = await doc("custom-sources.md");

describe("the connection guide's examples", () => {
  test("are those of site/content/docs/connecting.md; bun run generate updates them", () => {
    expect(examples).toEqual(extractExamples(guide));
  });

  test("cover every client the guide shows, with how to install it", () => {
    expect(
      examples.map((e) => [e.language, e.syntax, "install" in e ? e.install : undefined]),
    ).toEqual([
      ["Java", "java", undefined],
      ["Python", "python", "pip install confluent-kafka"],
      ["Go", "go", "go get github.com/twmb/franz-go"],
      ["Node.js", "js", "npm install @confluentinc/kafka-javascript"],
      ["Command line", "bash", undefined],
    ]);
    for (const example of examples) {
      expect(example.code.length).toBeGreaterThan(0);
      expect(example.code.endsWith("\n")).toBe(false);
    }
  });

  test("take the first code block of each section of Examples only", () => {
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
    expect(extractExamples(markdown)).toEqual([
      { language: "Ruby", syntax: "ruby", install: "gem install rdkafka", code: "puts 1" },
    ]);
  });
});

describe("the custom sources doc's examples", () => {
  test("are those of site/content/docs/custom-sources.md; bun run generate updates them", () => {
    expect(customSourceExamples).toEqual(extractExamples(customSources));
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
        "go get github.com/twmb/franz-go github.com/twmb/franz-go/pkg/sr github.com/twmb/avro",
      ],
      ["Node.js", "js", "npm install @confluentinc/kafka-javascript @confluentinc/schemaregistry"],
    ]);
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
