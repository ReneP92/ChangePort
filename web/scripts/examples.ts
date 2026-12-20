// Writes the client examples the console shows from the customer docs in
// site/content/docs, for bun run generate: the connection guide's to
// src/lib/connecting-examples.json, and the custom sources doc's to
// src/lib/custom-source-examples.json.
import { extractExamples } from "../src/lib/examples.ts";

for (const [doc, file] of [
  ["connecting.md", "connecting-examples.json"],
  ["custom-sources.md", "custom-source-examples.json"],
]) {
  const markdown = await Bun.file(
    new URL(`../../site/content/docs/${doc}`, import.meta.url),
  ).text();
  await Bun.write(
    new URL(`../src/lib/${file}`, import.meta.url),
    JSON.stringify(extractExamples(markdown), null, 2) + "\n",
  );
}
