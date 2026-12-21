// Renders the customer docs, content/docs/**/*.md, into the site's pages at
// docs/**/*.html, which Vite then builds like the site's other pages
// (docs/site.md). The pages are generated rather than committed, so that the
// Markdown is the one copy. The build fails on a page without a title or a
// first paragraph, a page missing from the docs' navigation, a link to a
// page or a section that does not exist, code where it is not tested, and a
// diagram that is missing or has no description.
import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { Marked, type Token, type Tokens } from "marked";
import { createHighlighter } from "shiki";

const root = path.join(import.meta.dirname, "..");
export const content = path.join(root, "content", "docs");
const out = path.join(root, "docs");

/**
 * The docs' navigation, in order: every page is in it once. Paths are
 * relative to content/docs, without .md.
 */
export const navigation: { title: string; pages: string[] }[] = [
  { title: "Start here", pages: ["index", "your-cluster", "connecting"] },
  {
    title: "Using Kafka",
    pages: [
      "topics",
      "consumer-groups",
      "delivery-guarantees",
      "postgres",
      "custom-sources",
      "reading-sources",
      "snowflake",
    ],
  },
  { title: "When something is wrong", pages: ["alerts", "troubleshooting/index"] },
  {
    title: "Troubleshooting",
    // In the order of the diagnosis rules (internal/diagnosis).
    pages: [
      "consumer-too-slow",
      "nobody-consuming",
      "behind-retention",
      "idle-consumers",
      "frequent-rebalances",
      "hot-partition",
      "partitions-added",
      "oversized-messages",
      "producer-errors",
      "producers-without-telemetry",
      "hanging-transaction",
      "open-transaction",
      "transactions-aborted",
      "producers-not-idempotent",
    ].map((rule) => `troubleshooting/${rule}`),
  },
];

/**
 * Every block of code the docs have, by page, the heading it is under and
 * its language. hack/connecting-guide-test.sh runs or checks each tested
 * one of the connection guide on kind, hack/custom-source-examples-test.sh
 * each of the custom sources page, hack/reading-sources-test.sh each of the
 * page on reading sources' topics, and internal/snowflake's tests each
 * of the Snowflake page, taking it by the same heading. The two AWS
 * commands of client.rack need an AWS account, and go untested. A block not listed
 * fails the build, as nothing would test it, and so does a listed one the
 * page lacks.
 */
const code: { page: string; heading: string; language: string; tested: boolean }[] = [
  { page: "connecting", heading: "Your connection details", language: "properties", tested: true },
  { page: "connecting", heading: "Set client.rack on consumers", language: "bash", tested: false },
  { page: "connecting", heading: "Set client.rack on consumers", language: "bash", tested: false },
  // Those that read a topic, then those that write to one.
  { page: "connecting", heading: "Java", language: "java", tested: true },
  { page: "connecting", heading: "Python", language: "python", tested: true },
  { page: "connecting", heading: "Go", language: "go", tested: true },
  { page: "connecting", heading: "Node.js", language: "js", tested: true },
  { page: "connecting", heading: "Command line", language: "bash", tested: true },
  { page: "connecting", heading: "Java", language: "java", tested: true },
  { page: "connecting", heading: "Python", language: "python", tested: true },
  { page: "connecting", heading: "Go", language: "go", tested: true },
  { page: "connecting", heading: "Node.js", language: "js", tested: true },
  { page: "connecting", heading: "Read, process, write in Java", language: "java", tested: true },
  // hack/custom-source-examples-test.sh runs these.
  { page: "custom-sources", heading: "Java", language: "java", tested: true },
  { page: "custom-sources", heading: "Python", language: "python", tested: true },
  { page: "custom-sources", heading: "Go", language: "go", tested: true },
  { page: "custom-sources", heading: "Node.js", language: "js", tested: true },
  // hack/reading-sources-test.sh runs these.
  { page: "reading-sources", heading: "Java", language: "java", tested: true },
  { page: "reading-sources", heading: "Python", language: "python", tested: true },
  { page: "reading-sources", heading: "Go", language: "go", tested: true },
  { page: "reading-sources", heading: "Node.js", language: "js", tested: true },
  // internal/snowflake's TestTheDocsSetupSQLIsTheConsoles and
  // TestTheDocsViewHidesDeletedRows test these.
  { page: "snowflake", heading: "The setup SQL", language: "sql", tested: true },
  { page: "snowflake", heading: "Hiding deleted rows", language: "sql", tested: true },
];

/** The languages code in the docs may be in. */
const languages = ["bash", "go", "java", "js", "properties", "python", "sql"] as const;

interface Heading {
  depth: number;
  id: string;
  text: string;
}

interface Page {
  name: string;
  url: string;
  title: string;
  description: string;
  html: string;
  headings: Heading[];
  links: string[];
}

/** A page's address on the site: index pages by their directory. */
export function url(name: string): string {
  return name === "index" || name.endsWith("/index")
    ? `/docs/${name.slice(0, -"index".length)}`
    : `/docs/${name}.html`;
}

/**
 * The anchor GitHub gives a heading, so that links to sections work alike
 * on the site and on GitHub: lowercase, punctuation but dashes and
 * underscores dropped, spaces as dashes.
 */
export function slug(text: string): string {
  return text
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s_-]/gu, "")
    .replace(/\s/g, "-");
}

const entities: Record<string, string> = {
  "&amp;": "&",
  "&lt;": "<",
  "&gt;": ">",
  "&quot;": '"',
  "&#39;": "'",
};

/** The image a paragraph holds alone, which is a diagram, if it does. */
function loneImage(tokens: Token[] | undefined): Tokens.Image | undefined {
  const [only] = tokens ?? [];
  return tokens?.length === 1 && only?.type === "image" ? (only as Tokens.Image) : undefined;
}

/** The text of a piece of HTML, for headings' anchors and descriptions. */
function plain(html: string): string {
  return html.replace(/<[^>]+>/g, "").replace(/&(amp|lt|gt|quot|#39);/g, (e) => entities[e] ?? e);
}

function escape(text: string): string {
  return text.replace(/[&<>"]/g, (c) => `&#${String(c.charCodeAt(0))};`);
}

function names(dir: string, prefix = ""): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
    entry.isDirectory()
      ? names(path.join(dir, entry.name), `${prefix}${entry.name}/`)
      : entry.name.endsWith(".md")
        ? [`${prefix}${entry.name.slice(0, -3)}`]
        : [],
  );
}

async function parse(name: string): Promise<Page> {
  const highlighter = await highlighting;
  const source = readFileSync(path.join(content, `${name}.md`), "utf8");
  const headings: Heading[] = [];
  const seen = new Map<string, number>();
  const links: string[] = [];
  const problems: string[] = [];
  const blocks = code.filter((block) => block.page === name);
  const ids = new Set<string>();
  // A diagram, written as an image of an SVG file in content/docs/images, as
  // GitHub shows it. It is drawn into the page, so that its text takes the
  // page's fonts, and its alt text is what screen readers read; its title,
  // if any, is its caption. Its file may hold nothing that would escape the
  // checks HTML is refused for, nor restyle the page.
  const diagram = (href: string, alt: string, title: string | null): string => {
    const file = path.posix.normalize(path.posix.join(path.posix.dirname(name), href));
    const source = path.join(content, file);
    if (!file.startsWith("images/") || !file.endsWith(".svg") || !existsSync(source)) {
      problems.push(`shows ${href}, which is not an SVG file in content/docs/images`);
      return "";
    }
    if (alt.trim() === "") {
      problems.push(`shows ${href} without alt text, which says what it shows`);
    }
    const svg = readFileSync(source, "utf8").trim();
    const root = /^<svg\s[^>]*>/.exec(svg)?.[0] ?? "";
    if (!root.includes(" viewBox=") || /\s(role|aria-label)=/.test(root)) {
      problems.push(
        `shows ${href}, which does not start with an <svg> with a viewBox and without a role or label`,
      );
      return "";
    }
    const refused = /<(style|script|foreignObject|a|image|use)[\s>/]|\son[a-z]+=|\shref=/i.exec(
      svg,
    );
    if (refused) {
      problems.push(
        `shows ${href}, which has ${refused[0].trim()}: a diagram draws shapes and text only`,
      );
      return "";
    }
    for (const [, id = ""] of svg.matchAll(/\sid="([^"]+)"/g)) {
      if (ids.has(id)) {
        problems.push(
          `shows ${href}, whose id ${id} another diagram on the page has: start its ids with its file's name`,
        );
      }
      ids.add(id);
    }
    const drawing = svg.replace(/^<svg\s/, `<svg role="img" aria-label="${escape(alt)}" `);
    const caption = title ? `<figcaption>${escape(title)}</figcaption>` : "";
    // The frame scrolls on a phone, so it takes the keyboard's focus too.
    return `<figure class="diagram"><div class="diagram-scroll" tabindex="0">${drawing}</div>${caption}</figure>\n`;
  };
  const marked = new Marked({
    gfm: true,
    renderer: {
      heading({ tokens, depth }) {
        const html = this.parser.parseInline(tokens);
        // GitHub numbers a heading's anchor when an earlier one has it.
        const base = slug(plain(html));
        const taken = seen.get(base) ?? 0;
        seen.set(base, taken + 1);
        const id = taken > 0 ? `${base}-${String(taken)}` : base;
        headings.push({ depth, id, text: plain(html) });
        if (depth === 1) {
          return `<h1>${html}</h1>\n`;
        }
        return `<h${String(depth)} id="${id}">${html}<a class="anchor" href="#${id}" aria-label="Link to this section">#</a></h${String(depth)}>\n`;
      },
      link({ href, title, tokens }) {
        const text = this.parser.parseInline(tokens);
        const titled = title ? ` title="${escape(title)}"` : "";
        if (/^(https?:|mailto:|%CONSOLE_URL%|%SITE_URL%)/.test(href)) {
          return `<a href="${escape(href)}"${titled}>${text}</a>`;
        }
        // A link to another page of the docs, as GitHub resolves it: a
        // path relative to this page's file, and perhaps a section.
        const [file = "", anchor] = href.split("#");
        const target = file
          ? path.posix
              .normalize(path.posix.join(path.posix.dirname(name), file))
              .replace(/\.md$/, "")
          : name;
        if (file && !file.endsWith(".md")) {
          problems.push(`links to ${href}, which is not a page of the docs`);
        }
        links.push(anchor ? `${target}#${anchor}` : target);
        const resolved = `${target === name && !file ? "" : url(target)}${anchor ? `#${anchor}` : ""}`;
        return `<a href="${escape(resolved)}"${titled}>${text}</a>`;
      },
      code({ text, lang }) {
        const heading = headings.at(-1)?.text ?? "";
        const listed = blocks.findIndex((b) => b.heading === heading && b.language === lang);
        if (listed < 0) {
          problems.push(
            `has ${lang ?? "unlabelled"} code under "${heading}", which nothing tests: code goes where a test runs it, and into code in scripts/docs.ts`,
          );
        } else {
          blocks.splice(listed, 1);
        }
        const language = languages.find((l) => l === lang);
        if (!language) {
          problems.push(`has code in ${lang ?? "no language"}, not one of ${languages.join(", ")}`);
          return "";
        }
        // Both themes' colors, the dark ones as variables that style.css
        // switches to in the dark theme.
        return highlighter.codeToHtml(text, {
          lang: language,
          themes: { light: "github-light-high-contrast", dark: "github-dark-high-contrast" },
        });
      },
      // A diagram is a paragraph of its own (see diagram below); a figure
      // cannot be in a paragraph, a heading or a link.
      image({ href }) {
        problems.push(`shows ${href} inside other text: a diagram is a paragraph of its own`);
        return "";
      },
      paragraph({ tokens }) {
        const image = loneImage(tokens);
        if (image) {
          const alt = plain(this.parser.parseInline(image.tokens, this.parser.textRenderer));
          return diagram(image.href, alt, image.title);
        }
        return `<p>${this.parser.parseInline(tokens)}</p>\n`;
      },
      html({ text }) {
        // Links, images and code in HTML would escape the checks above.
        if (!/^\s*<!--[\s\S]*-->\s*$/.test(text)) {
          problems.push(`has HTML, ${text.trim().slice(0, 40)}: write Markdown instead`);
        }
        return "";
      },
      table(token: Tokens.Table) {
        // Wide tables scroll on their own rather than the page sideways.
        const cell = (c: Tokens.TableCell, tag: string) =>
          `<${tag}${c.align ? ` style="text-align:${c.align}"` : ""}>${this.parser.parseInline(c.tokens)}</${tag}>`;
        const head = token.header.map((c) => cell(c, "th")).join("");
        const rows = token.rows.map((row) => `<tr>${row.map((c) => cell(c, "td")).join("")}</tr>`);
        return `<div class="table"><table><thead><tr>${head}</tr></thead><tbody>${rows.join("")}</tbody></table></div>\n`;
      },
    },
  });
  // One thing shown in several languages, as tabs (see languageRun), and
  // everything else as it comes.
  const render = (tokens: Token[]): string => {
    let html = "";
    for (let i = 0; i < tokens.length;) {
      const run = languageRun(tokens, i);
      if (run.length < 2) {
        html += marked.parser([tokens[i]!]);
        i++;
        continue;
      }
      const panels = run.map((section) => {
        const at = headings.length;
        const body = marked.parser(section.tokens);
        return { heading: headings[at]!, body, language: section.language };
      });
      const tabs = panels
        .map(
          ({ heading, language }) =>
            `<button type="button" id="tab-${heading.id}" data-tab data-language="${language}">${escape(heading.text)}</button>`,
        )
        .join("");
      html +=
        `<div class="code-tabs" data-code-tabs><div class="code-tabs-list" data-tablist hidden>${tabs}</div>` +
        panels
          .map(
            ({ heading, body, language }) =>
              `<section class="code-tab" id="panel-${heading.id}" data-panel data-language="${language}">${body}</section>`,
          )
          .join("") +
        `</div>\n`;
      i += run.reduce((sum, section) => sum + section.tokens.length, 0);
    }
    return html;
  };
  const tokens = marked.lexer(source);
  const html = render(tokens);
  const first = tokens.find((t) => t.type !== "space");
  // A diagram's paragraph has no words to describe the page with.
  const paragraph = tokens.find(
    (t): t is Tokens.Paragraph => t.type === "paragraph" && !loneImage(t.tokens),
  );
  if (first?.type !== "heading" || first.depth !== 1) {
    problems.push("does not start with its title, a # heading");
  }
  if (headings.filter((h) => h.depth === 1).length !== 1) {
    problems.push("has more than one # heading");
  }
  if (!paragraph) {
    problems.push("has no paragraph to describe it");
  }
  for (const block of blocks) {
    problems.push(
      `lacks the ${block.language} code under "${block.heading}" that scripts/docs.ts lists`,
    );
  }
  if (problems.length > 0) {
    throw new Error(problems.map((p) => `content/docs/${name}.md ${p}`).join("\n"));
  }
  return {
    name,
    url: url(name),
    title: headings[0]?.text ?? "",
    description: plain(marked.parseInline(paragraph?.text ?? "") as string).replace(/\s+/g, " "),
    html,
    headings,
    links,
  };
}

/** A section of a page: its heading, and everything up to the next of its depth or less. */
interface Section {
  tokens: Token[];
  language: string;
}

/**
 * The sections from tokens[from] that show one thing in several languages:
 * every section under one heading, ### or deeper, each with code of its
 * own before any heading under it, in a language of its own. A page shows
 * them as tabs, one per section, named by its heading (src/main.ts), and
 * as its sections without the script, as GitHub shows the Markdown.
 * Sections with code beside one without are separate things, and stay as
 * they are.
 */
function languageRun(tokens: Token[], from: number): Section[] {
  const first = tokens[from];
  if (first?.type !== "heading" || first.depth < 3) {
    return [];
  }
  const depth = first.depth;
  const isHeading = (t: Token | undefined, deepest: number): t is Tokens.Heading =>
    t?.type === "heading" && t.depth <= deepest;
  // The first section under its heading: the heading before it is its parent's.
  const before = tokens.slice(0, from).findLast((t) => isHeading(t, depth));
  if (before && (before as Tokens.Heading).depth === depth) {
    return [];
  }
  const run: Section[] = [];
  let start = from;
  while (isHeading(tokens[start], depth) && (tokens[start] as Tokens.Heading).depth === depth) {
    let end = start + 1;
    while (end < tokens.length && !isHeading(tokens[end], depth)) {
      end++;
    }
    const section = tokens.slice(start, end);
    const below = section.findIndex((t, i) => i > 0 && t.type === "heading");
    const code = section
      .slice(0, below < 0 ? undefined : below)
      .find((t): t is Tokens.Code => t.type === "code");
    if (!code?.lang || run.some((s) => s.language === code.lang)) {
      return [];
    }
    run.push({ tokens: section, language: code.lang });
    start = end;
  }
  return run;
}

const highlighting = createHighlighter({
  themes: ["github-light-high-contrast", "github-dark-high-contrast"],
  langs: [...languages],
});

/** The links between pages that lead nowhere. */
function brokenLinks(pages: Map<string, Page>): string[] {
  return [...pages.values()].flatMap((page) =>
    page.links.flatMap((link) => {
      const [target = "", anchor] = link.split("#");
      const linked = pages.get(target);
      if (!linked) {
        return [`content/docs/${page.name}.md links to ${target}.md, which does not exist`];
      }
      // The title has no anchor: a link to it is a link to the page.
      if (anchor && !linked.headings.some((h) => h.depth > 1 && h.id === anchor)) {
        return [`content/docs/${page.name}.md links to ${link}, a section ${target}.md lacks`];
      }
      return [];
    }),
  );
}

function sidebar(current: Page, pages: Map<string, Page>): string {
  // The troubleshooting pages show only among themselves: elsewhere their
  // index stands for them, and keeps the navigation short.
  const troubleshooting = current.name.startsWith("troubleshooting/");
  return navigation
    .filter((section) => troubleshooting || section.title !== "Troubleshooting")
    .map(
      (section) => `<div>
        <h2 class="docs-nav-title">${section.title}</h2>
        <ul>${section.pages
          .map((name) => {
            const page = pages.get(name);
            const here = name === current.name ? ' aria-current="page"' : "";
            return `<li><a href="${url(name)}"${here}>${escape(page?.title ?? name)}</a></li>`;
          })
          .join("")}</ul>
      </div>`,
    )
    .join("");
}

function layout(page: Page, pages: Map<string, Page>): string {
  const order = navigation.flatMap((s) => s.pages);
  const index = order.indexOf(page.name);
  const previous = pages.get(order[index - 1] ?? "");
  const next = pages.get(order[index + 1] ?? "");
  const sections = page.headings.filter((h) => h.depth === 2);
  const title = page.name === "index" ? "Changeport docs" : `${page.title}: Changeport docs`;
  return `<!doctype html>
<html lang="en">
  <head>
    <!-- include:head -->
    <title>${escape(title)}</title>
    <meta name="description" content="${escape(page.description)}" />
    <link rel="canonical" href="%SITE_URL%${page.url}" />
  </head>
  <body class="bg-white font-sans text-ink antialiased">
    <!-- include:header -->
    <div class="docs mx-auto max-w-6xl px-6">
      <nav aria-label="Docs" class="docs-nav max-lg:hidden">${sidebar(page, pages)}</nav>
      <main id="main" class="min-w-0 pt-8 pb-20 lg:pt-12">
        <details class="docs-menu lg:hidden">
          <summary>All docs</summary>
          <nav aria-label="Docs">${sidebar(page, pages)}</nav>
        </details>
        <article class="doc">${page.html}</article>
        <nav aria-label="Previous and next" class="docs-pager">
          ${previous ? `<a href="${previous.url}" rel="prev"><span>Previous</span>${escape(previous.title)}</a>` : "<span></span>"}
          ${next ? `<a href="${next.url}" rel="next"><span>Next</span>${escape(next.title)}</a>` : ""}
        </nav>
      </main>
      ${
        sections.length > 2
          ? `<nav aria-label="On this page" class="docs-toc max-xl:hidden">
        <h2 class="docs-nav-title">On this page</h2>
        <ul>${sections.map((h) => `<li><a href="#${h.id}">${escape(h.text)}</a></li>`).join("")}</ul>
      </nav>`
          : ""
      }
    </div>
    <!-- include:footer -->
  </body>
</html>
`;
}

/**
 * Renders every page of the docs into docs/, and returns their paths
 * relative to the site, for Vite to build.
 */
export async function renderDocs(): Promise<string[]> {
  const found = names(content).sort();
  const listed = navigation.flatMap((s) => s.pages);
  const problems = [
    ...found
      .filter((n) => !listed.includes(n))
      .map((n) => `content/docs/${n}.md is not in the docs' navigation (scripts/docs.ts)`),
    ...listed
      .filter((n) => !found.includes(n))
      .map((n) => `the docs' navigation lists ${n}, but content/docs/${n}.md does not exist`),
  ];
  if (problems.length > 0) {
    throw new Error(problems.join("\n"));
  }
  const pages = new Map((await Promise.all(found.map(parse))).map((p) => [p.name, p]));
  const broken = brokenLinks(pages);
  if (broken.length > 0) {
    throw new Error(broken.join("\n"));
  }
  rmSync(out, { recursive: true, force: true });
  return [...pages.values()].map((page) => {
    const file = path.join(out, `${page.name}.html`);
    mkdirSync(path.dirname(file), { recursive: true });
    writeFileSync(file, layout(page, pages));
    return path.relative(root, file);
  });
}
