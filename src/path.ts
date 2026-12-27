import { invalid, OpenDALError } from './errors.js';
import type { ListOptions } from './model.js';

export function normalizePath(path: string): string {
  if (typeof path !== 'string' || path.includes('\0') || path.includes('\\'))
    invalid('use a slash-separated storage path');
  const parts = path.split('/').filter((p) => p !== '' && p !== '.');
  if (parts.includes('..')) invalid('parent traversal is outside the storage root');
  return parts.length ? parts.join('/') + (path.endsWith('/') ? '/' : '') : '';
}
export function filePath(path: string) {
  const result = normalizePath(path);
  if (!result || result.endsWith('/')) throw new OpenDALError('IsADirectory', 'expected a file path');
  return result;
}
export function directoryPath(path: string) {
  const result = normalizePath(path);
  if (result && !result.endsWith('/')) throw new OpenDALError('NotADirectory', 'directory paths end with /');
  return result;
}
export function pair(from: string, to: string): [string, string] {
  const a = filePath(from),
    b = filePath(to);
  if (a === b) throw new OpenDALError('IsSameFile', 'source and destination are the same file');
  return [a, b];
}
export function parent(path: string) {
  return path.slice(0, path.lastIndexOf('/') + 1);
}
export function compare(a: string, b: string) {
  return Buffer.compare(Buffer.from(a), Buffer.from(b));
}
export function encodePath(path: string) {
  return path
    .split('/')
    .map((p) =>
      encodeURIComponent(p).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase()),
    )
    .join('/');
}

// Component matching uses sets of cursor positions so repeated wildcards stay bounded.
type Token = '*' | ((char: string) => boolean) | Token[][];
function parsePart(pattern: string) {
  const chars = Array.from(pattern);
  let i = 0;
  function parse(nested = false): Token[] {
    const tokens: Token[] = [];
    while (i < chars.length) {
      const c = chars[i++]!;
      if (nested && (c === ',' || c === '}')) {
        i--;
        break;
      }
      if (c === '*') {
        if (chars[i] === '*') invalid('** must be a complete glob component');
        tokens.push('*');
      } else if (c === '?') tokens.push(() => true);
      else if (c === '{') {
        if (nested) invalid('nested glob alternatives');
        const choices = [parse(true)];
        while (chars[i] === ',') {
          i++;
          choices.push(parse(true));
        }
        if (chars[i++] !== '}' || choices.length < 2 || choices.some((g) => !g.length))
          invalid('invalid glob alternatives');
        tokens.push(choices);
      } else if (c === '[') {
        const negate = chars[i] === '!' || chars[i] === '^';
        if (negate) i++;
        const ranges: [number, number][] = [];
        function character() {
          if (chars[i] === '\\') i++;
          return chars[i++]?.codePointAt(0) ?? invalid('invalid glob character class');
        }
        while (i < chars.length && chars[i] !== ']') {
          const first = character();
          let last = first;
          if (chars[i] === '-' && chars[i + 1] !== ']') {
            i++;
            last = character();
          }
          if (last < first) invalid('reversed glob range');
          ranges.push([first, last]);
        }
        if (!ranges.length || chars[i++] !== ']') invalid('invalid glob character class');
        tokens.push(
          (ch) => ranges.some(([a, b]) => ch.codePointAt(0)! >= a && ch.codePointAt(0)! <= b) !== negate,
        );
      } else {
        if (c === '}') invalid('unmatched glob brace');
        const literal = c === '\\' ? (chars[i++] ?? invalid('trailing glob escape')) : c;
        tokens.push((ch) => ch === literal);
      }
    }
    return tokens;
  }
  const tokens = parse();
  return (name: string) => {
    const value = Array.from(name);
    function match(sequence: Token[], positions: Set<number>) {
      for (const token of sequence) {
        if (!positions.size) break;
        const next = new Set<number>();
        if (token === '*') {
          let start = value.length;
          for (const p of positions) start = Math.min(p, start);
          for (let p = start; p <= value.length; p++) next.add(p);
        } else if (Array.isArray(token)) {
          for (const choice of token) for (const p of match(choice, positions)) next.add(p);
        } else for (const p of positions) if (p < value.length && token(value[p]!)) next.add(p + 1);
        positions = next;
      }
      return positions;
    }
    return match(tokens, new Set([0])).has(value.length);
  };
}
export function listing(prefix: string, options: ListOptions) {
  const { glob, startAfter } = options;
  const after = startAfter && normalizePath(startAfter);
  const base = parent(prefix);
  let globMatch: ((s: string) => boolean) | undefined;
  let recursive = !!options.recursive;
  if (glob !== undefined) {
    const directories = glob.endsWith('/');
    const components = (directories ? glob.slice(0, -1) : glob).split('/');
    if (components.some((c) => !c || c === '.' || c === '..')) invalid('expected a relative glob pattern');
    const matchers = components.map((c) => (c === '**' ? null : parsePart(c)));
    recursive = components.length > 1 || matchers[0] === null;
    globMatch = (path) => {
      if (directories && !path.endsWith('/')) return false;
      const relative = path.slice(base.length).replace(/\/$/, '');
      if (!relative) return false;
      const parts = relative.split('/');
      let positions = new Set([0]);
      for (const matcher of matchers) {
        const next = new Set<number>();
        for (const p of positions) {
          if (!matcher) {
            for (let j = p; j <= parts.length && !next.has(j); j++) next.add(j);
          } else if (p < parts.length && matcher(parts[p]!)) next.add(p + 1);
        }
        positions = next;
      }
      return positions.has(parts.length);
    };
  }
  return {
    recursive,
    accept: (path: string) =>
      path.startsWith(prefix) && (!after || compare(path, after) > 0) && (!globMatch || globMatch(path)),
  };
}
