/** The names of sources of either kind, which their topics or user carry. */
const sourceName = /^[a-z]([a-z0-9-]*[a-z0-9])?$/;

/** What is wrong with a source's name, or null; an empty one is nothing yet. */
export function sourceNameProblem(name: string, maxLength: number): string | null {
  if (name === "") {
    return null;
  }
  if (name.length > maxLength) {
    return `Use at most ${String(maxLength)} characters.`;
  }
  return sourceName.test(name)
    ? null
    : "Use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit.";
}
