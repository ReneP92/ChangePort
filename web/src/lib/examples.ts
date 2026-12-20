/**
 * The client examples of the customer docs, which tests run against a
 * cluster on kind: the connection guide's, site/content/docs/connecting.md
 * (hack/connecting-guide-test.sh), and the custom sources doc's producers,
 * site/content/docs/custom-sources.md (hack/custom-source-examples-test.sh).
 * The console shows the same code. bun run generate extracts them into
 * connecting-examples.json and custom-source-examples.json, and unit tests
 * check they are up to date.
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
export const passwordVariable = `export KAFKA_PASSWORD="$(sed -n 's/.*password="\\([^"]*\\)".*/\\1/p' client.properties)"`;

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
 * Takes each section of a doc's Examples, in order: its first code
 * block, and the command in parentheses before it that installs the client.
 */
export function extractExamples(markdown: string): Example[] {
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
      inExamples = line === "## Examples";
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
