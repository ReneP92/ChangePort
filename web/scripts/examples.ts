// Writes the client examples the console shows from the customer docs in
// site/content/docs, for bun run generate: the connection guide's to
// src/lib/connecting-examples.json, and the custom sources doc's to
// src/lib/custom-source-examples.json.
import { extractExamples } from "../src/lib/examples.ts";

const doc = (name: string) =>
  Bun.file(new URL(`../../site/content/docs/${name}`, import.meta.url)).text();
const write = (name: string, examples: unknown) =>
  Bun.write(
    new URL(`../src/lib/${name}`, import.meta.url),
    JSON.stringify(examples, null, 2) + "\n",
  );

const guide = await doc("connecting.md");
await write("connecting-examples.json", {
  reading: extractExamples(guide, "Reading a topic"),
  writing: extractExamples(guide, "Writing to a topic"),
});
await write(
  "custom-source-examples.json",
  extractExamples(await doc("custom-sources.md"), "Examples"),
);
