import { CodeBlock } from "@/components/CodeBlock";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { Example } from "@/lib/examples";

/** One program in every language, with what it does when there are several. */
export interface Program {
  title?: string;
  examples: Example[];
}

/**
 * The shell lines that set the variables a doc's examples read, and the
 * examples themselves, a tab per language of the first program.
 */
export function Examples({
  programs,
  environment,
}: {
  programs: [Program, ...Program[]];
  environment: string;
}) {
  const languages = programs[0].examples.map((example) => example.language);
  return (
    <>
      <CodeBlock label="Shell" code={environment} />
      <Tabs defaultValue={languages[0]} className="gap-3">
        {/* The tabs scroll sideways on phones rather than the page. */}
        <div className="-mx-1 overflow-x-auto px-1 pb-1">
          <TabsList>
            {languages.map((language) => (
              <TabsTrigger key={language} value={language} className="px-2.5">
                {tabName(language)}
              </TabsTrigger>
            ))}
          </TabsList>
        </div>
        {languages.map((language) => (
          <TabsContent key={language} value={language} className="flex flex-col gap-3">
            <Programs programs={programs} language={language} />
          </TabsContent>
        ))}
      </Tabs>
    </>
  );
}

/** The programs in one language, after how to install the client they share. */
function Programs({ programs, language }: { programs: Program[]; language: string }) {
  const shown = programs.flatMap(({ title, examples }) =>
    examples.filter((e) => e.language === language).map((example) => ({ title, example })),
  );
  const install = shown[0]?.example.install;
  return (
    <>
      {install && <CodeBlock label="Install the client" code={install} />}
      {shown.map(({ title, example }) => (
        <CodeBlock key={title ?? ""} label={title ?? tabName(language)} code={example.code} />
      ))}
    </>
  );
}

/** The JavaScript example runs on Node.js, which the guide's heading names. */
function tabName(language: string): string {
  return language === "Node.js" ? "JavaScript (Node.js)" : language;
}
