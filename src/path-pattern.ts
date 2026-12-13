// Path patterns of file triggers. The same code as the app's lib/files/utils/path-pattern.ts: keep them identical.

/**
 * A glob over workspace file paths (`inbox/*.pdf`): `*` matches inside one folder, `**` across folders (`inbox/**` or
 * `inbox/**\/*.pdf`), `?` one character. Leading slashes are ignored; an empty pattern matches every file.
 */
export function pathPatternRegex(pattern: string | null | undefined): RegExp {
  const p = (pattern ?? "").trim().replace(/^\/+/, "");
  if (!p) return /^.*$/;
  let out = "";
  for (let i = 0; i < p.length; i++) {
    const c = p[i];
    if (c === "*" && p[i + 1] === "*") {
      const slash = p[i + 2] === "/";
      out += slash ? "(?:.*/)?" : ".*";
      i += slash ? 2 : 1;
    } else if (c === "*") out += "[^/]*";
    else if (c === "?") out += "[^/]";
    else out += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
  }
  return new RegExp(`^${out}$`);
}

/** Whether a workspace file path (`inbox/a.pdf`) matches a trigger's pattern. */
export function matchesPathPattern(pattern: string | null | undefined, path: string): boolean {
  return pathPatternRegex(pattern).test(path);
}

/**
 * `{{ vars.NAME }}` in a path: the workspace variable's value in the trigger's environment, put in before the glob is read
 * (so a value may hold `*` or `**` too). Use it only with `replace` / `matchAll`: it is global.
 */
export const PATH_VARIABLE = /\{\{\s*vars\.([A-Z][A-Z0-9_]*)\s*\}\}/g;

/** The names of the variables a path pattern reads, sorted. */
export function pathPatternVariables(pattern: string | null | undefined): string[] {
  return [...new Set([...(pattern ?? "").matchAll(PATH_VARIABLE)].map((match) => match[1]))].sort();
}

/**
 * The pattern with each `{{ vars.NAME }}` replaced by its value (a number or boolean as text), repeated slashes made one.
 * Null when a variable has no value there (or an empty one): the trigger then matches no file, rather than more files than meant.
 */
export function resolvePathPattern(pattern: string | null | undefined, vars: Record<string, unknown>): string | null {
  let missing = false;
  const resolved = (pattern ?? "").replace(PATH_VARIABLE, (_, name: string) => {
    const value = vars[name];
    if ((typeof value === "string" && value !== "") || typeof value === "number" || typeof value === "boolean") return String(value);
    missing = true;
    return "";
  });
  return missing ? null : resolved.replace(/\/{2,}/g, "/");
}
