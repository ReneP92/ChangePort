/**
 * The client examples of the customer docs, which tests run against a
 * cluster on kind: the connection guide's programs that read a topic and
 * those that write to one, site/content/docs/connecting.md
 * (hack/connecting-guide-test.sh), the custom sources doc's producers,
 * site/content/docs/custom-sources.md (hack/custom-source-examples-test.sh),
 * and the programs that read a source's topic,
 * site/content/docs/reading-sources.md (hack/reading-sources-test.sh). The
 * console shows the same code. bun run generate extracts them into
 * connecting-examples.json, custom-source-examples.json and
 * reading-sources-examples.json, and unit tests check they are up to date.
 */
export interface Example {
  /** The heading of its section, such as "Python". */
  language: string;
  /** The code block's language, such as "python". */
  syntax: string;
  /** How to install the client, when the guide says, such as "pip install confluent-kafka". */
  install?: string;
  code: string;
}

/**
 * The shell line that sets the password the examples read: it comes from
 * client.properties, which admins download, so that it never shows on
 * screen.
 */
const passwordVariable = `export KAFKA_PASSWORD="$(sed -n 's/.*password="\\([^"]*\\)".*/\\1/p' client.properties)"`;

/**
 * The topics the cluster's general credentials write to, which no source
 * writes: Kafka refuses their messages to a source's topics.
 */
export function writableTopics<T extends { sources: unknown[] }>(topics: T[]): T[] {
  return topics.filter((topic) => topic.sources.length === 0);
}

/** What a program connects to the cluster with, and the topic it reads or writes. */
export interface ExampleConnection {
  bootstrap: string;
  username: string;
  topic: string;
}

/**
 * The shell lines that set the variables every example reads, and between
 * them and the topic those only some do.
 */
export function exampleEnvironment(
  { bootstrap, username, topic }: ExampleConnection,
  more: string[] = [],
): string {
  return [
    `export KAFKA_BOOTSTRAP=${bootstrap}`,
    `export KAFKA_USERNAME=${username}`,
    passwordVariable,
    ...more,
    `export TOPIC=${topic}`,
  ].join("\n");
}

/**
 * The environment of the examples that read a topic, which those that write
 * one can share, with the schema registry's address for those that read a
 * source's topic.
 */
export function readingEnvironment(connection: ExampleConnection, registryURL?: string): string {
  return exampleEnvironment(connection, [
    "# On AWS, the ID of the availability zone your app runs in, such as use1-az1",
    'export KAFKA_CLIENT_RACK=""',
    ...(registryURL ? [`export SCHEMA_REGISTRY_URL=${registryURL}`] : []),
  ]);
}

/** The languages most teams new to Kafka start in, by the docs' headings. */
export const starterLanguages = ["Python", "Go", "Node.js"];

/** Every example, those in the starter languages first. */
export function startersFirst(examples: Example[]): Example[] {
  return [
    ...starterLanguages.flatMap((language) => examples.filter((e) => e.language === language)),
    ...examples.filter((e) => !starterLanguages.includes(e.language)),
  ];
}

/**
 * Takes each language under a heading of a doc, in order: its first code
 * block, and the command in parentheses before it that installs the client.
 */
export function extractExamples(markdown: string, heading: string): Example[] {
  const examples: Example[] = [];
  let inExamples = false;
  let current: { language: string; prose: string[] } | null = null;
  let code: { syntax: string; lines: string[] } | null = null;
  for (const line of markdown.split("\n")) {
    if (code) {
      if (line === "```") {
        if (current) {
          const install = /\(`([^`]+)`\)/.exec(current.prose.join(" "))?.[1];
          examples.push({
            language: current.language,
            syntax: code.syntax,
            ...(install ? { install } : {}),
            code: code.lines.join("\n").trimEnd(),
          });
          current = null;
        }
        code = null;
      } else {
        code.lines.push(line);
      }
      continue;
    }
    if (line.startsWith("## ")) {
      inExamples = line === `## ${heading}`;
      current = null;
    } else if (inExamples && line.startsWith("### ")) {
      current = { language: line.slice(4), prose: [] };
    } else if (line.startsWith("```")) {
      code = { syntax: line.slice(3), lines: [] };
    } else if (current) {
      current.prose.push(line);
    }
  }
  return examples;
}
