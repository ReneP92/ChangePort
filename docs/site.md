# The landing site

`site/` is the public site at the domain's root: what Changeport is, how a
trial works, questions and answers, and the call to action that leads to
the console's trial request (`<console>/trial`). It also holds the
customer docs, under `/docs/` (see [The customer docs](#the-customer-docs)),
and the privacy policy and the terms, as plain-language drafts for legal
review before launch.

It is plain HTML with Tailwind's CSS in the console's brand
([docs/brand](brand)), and one small script with no framework,
`site/src/main.ts`, for its animations and interactive parts: the hero's
map of data streaming through Changeport, which plays a story of an app
and then a source falling behind and the alerts Changeport raises (a column
of labels on phones, whose text keeps its size), and also tells the same in
plain words, with the latest change under it, the Postgres change data capture demo,
the lag simulator and the console tour. There are no cookies, no analytics and no
third-party requests. Vite builds it into `site/dist`, a folder of static
files, which CloudFront serves from a private bucket in the prod account
(see [Publishing](#publishing)).

The page is complete without the script: sections show, every console
screen shows, and the demos show a still state. The script only adds to it,
and keeps still for visitors who ask their system for reduced motion: the
diagrams pause, nothing rises into view, and the tour waits to be clicked.

## Working on it

```bash
just site-dev     # hot reload on http://localhost:5174
just site-build   # site/dist
just site-check   # type-check, format-check, build, test, then Lighthouse
```

- **Pages** are `site/index.html`, `site/privacy.html`, `site/terms.html`
  and `site/404.html`, which the host serves for an address it has no page
  for, asking search engines not to index it.
  A new page also goes into `build.rolldownOptions.input` in
  `site/vite.config.ts`, and into the pages that `site/scripts/lighthouse.ts`
  audits.
- **Shared parts**, such as the header and footer, are in
  `site/src/partials`. A page includes one where it says
  `<!-- include:header -->`.
- **The hero's map** is drawn by `site/scripts/streams.ts` where the
  page says `<!-- include:streams -->`, as cards laid out in em off a font
  size that follows its width, so that it scales as one drawing, and the
  latest changes where it says `<!-- include:latest -->`.
  `site/src/main.ts` plays its story. Both take the model from
  `site/src/model.ts`: its sources and apps, which app subscribes to which
  source, what Changeport watches, what each card says at each level of
  changes waiting, and the second of the story the page starts at. The phone column and the
  plain words are written in `index.html`, and a test checks that they
  route as the model does.
- **Addresses** come from the environment when the site is built:
  `CHANGEPORT_CONSOLE_URL`, where Sign in and every call to action lead
  (`http://localhost:8088` by default, the console on kind), and
  `CHANGEPORT_SITE_URL`, for the canonical links (`http://localhost:4174`,
  `vite preview`'s address). Pages write them as `%CONSOLE_URL%` and
  `%SITE_URL%`.
- **The stylesheet** is put into each page as a `<style>` when the site is
  built, so the browser can draw it without a second request.
- **Fonts** are preloaded, the Latin Geist and Geist Mono, and optional
  rather than swapped in (`steadyFonts` in `site/vite.config.ts`): a page
  uses them if they arrive in its first moment, and otherwise keeps the
  system font until the next page, which finds them cached. Swapping them in
  late moves text that is already drawn, which Lighthouse counts as layout
  shift, and Linux's fallback fonts, as CI has, differ from Geist enough to
  fail the check.
- **Animations** are CSS transitions and keyframes, and SMIL for the moving
  dots of the SVG diagrams. Anything that hides content until it animates
  sits behind the `js` class, which an inline script puts on the root
  element, so that the page never depends on the script to show. Elements
  with `data-reveal` rise into view; `--delay` staggers them.

## The customer docs

The docs customers build with are on the site, under `/docs/`: public, so
that a link from an alert or a diagnosis works without signing in, a
prospect can read them, and search engines find them. They are written in
Markdown, in `site/content/docs`, which GitHub shows as it is, and
`site/scripts/docs.ts` renders them into pages when the site is built, or
again as they change under `just site-dev`. The pages are written into
`site/docs`, which git ignores, so that the Markdown is the one copy.

- **Plain language first, Kafka's terms second.** Each page starts with its
  title and a paragraph that says what it is about, which is its
  description for search engines.
- **One page per diagnosis rule,** under `troubleshooting/`, named by the
  rule. A test in `internal/diagnosis` fails a rule without its page.
- **Links between pages** are relative links to the Markdown files, as
  GitHub follows them, with the sections' anchors as GitHub makes them. The
  build turns them into the pages' addresses, and fails on a link to a page
  or a section that does not exist.
- **The navigation** is `navigation` in `site/scripts/docs.ts`; the build
  fails on a page it lacks, and on one it names that does not exist. The
  troubleshooting pages show in it only among themselves.
- **Code** is allowed only where a test runs or checks it, as
  `site/scripts/docs.ts` lists: the connection guide's examples, which
  `hack/connecting-guide-test.sh` runs on kind, the custom sources page's
  producers, which `hack/custom-source-examples-test.sh` runs there, and the
  Snowflake page's SQL, which `internal/snowflake`'s tests take; elsewhere it fails the
  build, as nothing would test it.
- **One thing in several languages,** written as `###` sections in a row,
  each with its own code in a language of its own (Java, Python, Go and so
  on), shows as tabs, one per section, named by its heading. The reader's
  choice holds for every such group on every page, and for their next
  visit where the browser lets the page remember it; a link to one of the
  sections opens its tab. Without the script, and on GitHub, they are the
  sections they are written as.
- **Diagrams** are SVG files in `site/content/docs/images`, each a
  Markdown image in a paragraph of its own,
  `![what it shows](images/table-copy.svg "Its caption")`, which GitHub
  shows as an image. The build draws each into its page, so its text takes
  the page's fonts and its alt text is what screen readers read. It fails
  on a diagram in other text, one outside `images/`, without alt text, or
  without a `viewBox`, and on one with links, styles, scripts or other
  images, which would escape the docs' checks or restyle the page. Its ids
  start with its file's name, so that two diagrams on a page never share
  one. They are drawn in the site's colors (ink, teal and greys, and red
  for what is dropped) at about 720 wide, and shrink to four fifths of
  that at most, then scroll sideways in their frame on a phone. The dark
  theme turns their lightness over and keeps their hues, so draw them in
  the light theme's colors only. HTML is refused, as in the rest of the
  docs.
- **Code is highlighted** when the site is built (Shiki, its high-contrast
  light and dark themes, the dark one's colors as variables the dark theme
  switches to), so the pages need no script for it.
- **Folders' index pages,** such as `/docs/`, are served by the CloudFront
  function that redirects www (`terraform/modules/static-site`), as the
  bucket has no folders.

The console links each diagnosis, alert and topic change warning to its
page. It and the provisioner learn where the docs are from
`CHANGEPORT_DOCS_URL`; on kind that is `http://localhost:5174/docs`, so the
links work while `just site-dev` runs.

## Tests

`site/tests` checks the interactive parts in Chromium against the build, on
a desktop and a phone: that the lag simulator alerts past a minute behind
and resolves, that the tour switches screens by click, arrow keys and by
itself, that the questions open, that phones get a menu and nothing scrolls
sideways, that the hero tells its streams in plain words and back, that
reduced motion keeps the hero still, that without the script every section
and console screen shows, and that the docs lead from
page to page with nothing scrolling sideways, and that the theme follows the
system until the reader turns it. axe checks every page, and a page of each
kind of the docs, in both themes, for accessibility violations, such as
text or code without enough contrast, with
reduced motion so that every section is on show: Lighthouse only audits
what is visible on load, and misses what waits to rise into view.

## Colors and copy

The site leads with real-time data streams and their observability, and
mentions Kafka as what runs under the hood. Its palette is crisp white with
near-black text (`--color-ink`), neutral greys, `--color-mist` to set every
other section apart, and the brand's teal as the one accent, kept apart from
the navy and blues of other streaming products. Small grey text is
`neutral-600` or darker wherever it may sit on mist.

There is a dark theme as well. It follows the reader's system until they
turn it with the header's button (on a phone, the menu's), and then keeps
their choice in `localStorage`. An inline script in `head.html` sets
`data-theme` on the root before the page draws, so it never flashes the
other theme; without the script the site is light. Every color is a token
in `site/src/style.css`, set for both themes there, and the dark theme
turns the greys over, so `text-ink`, `bg-white` and `neutral-600` keep
their contrast in both. Write new colors as tokens or the palette entries
`style.css` sets for both themes, never as hex codes, which stay as they
are; Tailwind's other colors, such as `teal-300`, are the same in both. The parts that are
dark in both themes, such as the announcement, the console-like cards and
the closing call to action, say `data-theme="light"`, which keeps the
light palette inside them; cards of them also take `island` for an edge
in the dark theme. The console screens stay light, as the console is.

On wide screens the hero fills the screen under the announcement and the
header, so the next section starts exactly at the fold, whatever the
screen's height, instead of peeking in cut off.

## Console screens

The console screens the site shows are WebP images in
`site/public/screens`, committed: four screens, the overview, lag, the
timeline and the topology map, each at its full size and at the widths the
pages' `srcset` attributes name, in the console's light theme and, with
`-dark` in their names, its dark one. The tour shows the pair that matches
the site's theme, each in a `<picture>` that the other theme hides, so the
browser loads only the one on show. Phones get crops of the console's phone
layout, through a `<picture>` `<source>`, since the desktop's would be too
small to read.

They are cropped from the real console on kind at twice the pixels, both
themes from one scene, so that a pair shows the same: a customer whose
admin, a Clerk test user named Ada Lovelace, created its topics in the
console; `kafka-producer-perf-test.sh` writing to `orders`, `clickstream`
and `payments`; consumer groups `billing`, `fraud-checks` and
`search-indexer`, the last stopped until it is past a lowered lag
threshold, so that its alert fires; and a Postgres source, `shop`, over the
stand-in database while rows change in it. Restarting two groups and
creating one more topic gives the timeline its latest changes. When the
console changes enough that a screen looks dated, set the scene up again,
capture both themes by hand, and replace the files at the same sizes.

## Lighthouse

`just site-check` serves the build with `vite preview` and audits every
page, and the docs' index, connection guide and a troubleshooting page,
with Lighthouse, on a throttled phone and on a desktop, in the Chromium
that Playwright installs. It fails unless every page scores at least 95 for
performance, accessibility, best practices and SEO, and names the audits
that fell short. Its reports are in `site/lighthouse`; CI runs it, after the tests, in the
`Site tests and Lighthouse` job, and uploads both reports as the
`site-reports` artifact when it fails.

## Publishing

Once prod is applied, `.github/workflows/publish-site.yml` checks the site
(`just site-check`) on every push to main and builds it for the domain, with
the console at `console.<domain>`, then publishes main's newest commit to
its bucket behind CloudFront (`hack/publish-site.sh`,
[terraform/README.md](../terraform/README.md#landing-site-modulesstatic-site-prod-only)).
It does not wait for the rest of CI, so a merge reaches visitors a few
minutes after it lands. A merge whose other checks fail goes live all the
same: of the checks on the customer docs, Go's tests of the alerts' links
and the core suite's run of the connection guide's examples run in CI only.
The tests and the build run without the publish role, which only the job
that uploads gets.

Each page carries a Content-Security-Policy, which the build writes into it:
the site's own files only, and of inline scripts only those the page was
built with, by their hashes. A new inline script is covered on the next
build, and a test fails if anything on a page is refused. CloudFront adds
the headers a page cannot set for itself, such as HSTS and the refusal to be
framed.
