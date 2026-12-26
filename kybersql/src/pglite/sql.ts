// The `sql` tag and its values for a Postgres in the browser. postgres.js, which the rest of kybersql
// is, runs on Node's sockets and Buffer and exports none of its parts, so what makes the same
// `` sql`…` `` the same statement is written again here, from its src/build.js and src/types.js at the
// version package.json pins; test/pglite-sql.test.ts holds the two together.
import type { AdaptedQuery } from "../adapted.ts";
import type { RawResult } from "./engine.ts";
import type { LocalLiveQuery } from "./index.ts";

/**
 * What the server or the device's own Postgres refused, its fields under postgres.js's names. What kybersql's
 * client rejects with is one of these too, by its name, since its class is the driver's: a function that runs
 * on both catches either.
 */
export class PostgresError extends Error {
  override name = "PostgresError";
  /** The SQLSTATE. */
  declare code: string;
  declare severity?: string;
  declare detail?: string;
  declare hint?: string;
  declare position?: string;
  declare schema_name?: string;
  declare table_name?: string;
  declare column_name?: string;
  declare constraint_name?: string;
  constructor(fields: { message: string; code: string } & Record<string, unknown>) {
    super(fields.message);
    Object.assign(this, fields);
  }
  static override [Symbol.hasInstance](x: unknown): boolean {
    return x instanceof Error && x.name === "PostgresError";
  }
}

/** The device's database was closed, or could not be opened, before it answered. kybersql's is one of these too, as with `PostgresError`. */
export class ConnectionError extends Error {
  override name = "ConnectionError";
  readonly code: string;
  constructor(code: string, message: string, cause?: unknown) {
    super(message, cause === undefined ? undefined : { cause });
    this.code = code;
  }
  static override [Symbol.hasInstance](x: unknown): boolean {
    return x instanceof Error && x.name === "ConnectionError";
  }
}

/** A promise and what settles it. */
export function deferred<T = void>(): { promise: Promise<T>; resolve(value: T): void; reject(e: unknown): void } {
  let settle!: { resolve(value: T): void; reject(e: unknown): void };
  const promise = new Promise<T>((resolve, reject) => (settle = { resolve, reject }));
  return { promise, ...settle };
}

/** An error of the client's own, as postgres.js words one. */
export const generic = (code: string, message: string) => Object.assign(new Error(`${code}: ${message}`), { code });

// ---------------------------------------------------------------------------------------------
// A statement from a template.

/** A parameter: its text where its type is known here, else its value, to be written as the statement's type for it. */
export interface Bound {
  oid: number;
  text?: string | null;
  value?: unknown;
}

export interface Built {
  text: string;
  params: Bound[];
}

/** Types an ORM's mapping reads as Postgres's text and writes as text itself, by oid (adapted.ts). */
export type Raw = NonNullable<AdaptedQuery.Props["raw"]>;

/** A query or a fragment, as its template and values. */
export interface Template {
  readonly [isTemplate]: true;
  readonly strings: readonly string[];
  readonly args: readonly unknown[];
  /** Whether it came from a tagged template: `unsafe` text is itself, and its values its parameters. */
  readonly tagged: boolean;
  readonly raw?: Raw | undefined;
}

/** What a library that runs transactions itself is given (kysely.ts, effect.ts): the device's connection, without `begin()`'s function. */
export const connection = Symbol("connection");
export interface Connection {
  begin(mode: string): Promise<string>;
  end(tx: string, commit: boolean): Promise<void>;
  query(text: string, parameters: readonly unknown[], tx?: string): Promise<Record<string, unknown>[] & { count: number; command: string }>;
  /** For a library with its own reading of each type: values go in and come out as Postgres's text. */
  run(built: Built, tx?: string): Promise<RawResult>;
  watch(built: Built, signal: AbortSignal, read: (raw: RawResult) => (row: RawResult["rows"][number]) => unknown): Promise<Pick<LocalLiveQuery<any>, "data" | "batches">>;
}

export const isTemplate = Symbol("template");
/** What tells one query from another: the client that made it, and its text and values. react.ts asks. */
export const asked = Symbol("asked");
/** Values as one text. What JSON has no word for is told apart all the same. */
export const keyOf = (x: unknown): string => JSON.stringify(x, (_, v) => (typeof v === "bigint" || (typeof v === "number" && !Number.isFinite(v)) ? `${typeof v} ${v}` : v));
const template = (x: unknown): x is Template => typeof x === "object" && x !== null && (x as Partial<Template>)[isTemplate] === true;

class NotTagged {
  then(): never {
    throw generic("NOT_TAGGED_CALL", "Query not called as a tagged template literal");
  }
}

/** `sql("name")`: a name, quoted, or a helper where words follow it. */
export class Identifier extends NotTagged {
  readonly value: string;
  constructor(value: string) {
    super();
    this.value = value;
  }
}

/** `sql(value, ...columns)`: what it writes depends on the words before it. */
export class Builder extends NotTagged {
  readonly first: any;
  readonly rest: any[];
  constructor(first: unknown, rest: unknown[]) {
    super();
    this.first = first;
    this.rest = rest;
  }
}

/** Fragments joined by one of their own: `` sql` and `.join(filters) ``. */
export class Join {
  readonly separator: Template;
  readonly items: readonly unknown[];
  constructor(separator: Template, items: readonly unknown[]) {
    this.separator = separator;
    this.items = items;
  }
}
export const JOIN = Object.assign(["", ""], { raw: ["", ""] });

/** A value with its type: `sql.json(…)`, `sql.typed(value, oid)`. */
export class Parameter {
  readonly value: unknown;
  readonly type: number;
  constructor(value: unknown, type: number) {
    this.value = value;
    this.type = type;
  }
}

export function build(query: Template): Built {
  const params: Bound[] = [];
  if (query.tagged) return { text: stringify(query, params), params };
  // An ORM has made JSON text already. Any other type's text is itself either way.
  const written = query.raw?.bind?.some((oid) => JSON_TYPES.includes(oid));
  for (const x of query.args) written && typeof x === "string" ? params.push({ oid: 0, text: x }) : bind(x, params);
  return { text: query.strings[0]!, params };
}

function stringify(q: Template, o: Bound[]): string {
  let text = q.strings[0]!;
  for (let i = 1; i < q.strings.length; i++) text += part(text, q.args[i - 1], o, q.strings[i]) + q.strings[i];
  return text;
}

function part(before: string, x: unknown, o: Bound[], after = ""): string {
  if (template(x) && x.strings === JOIN) return joined(x.args[0] as Join, o, before, after);
  if (x instanceof Builder) return helper(before, x, o);
  if (template(x)) return fragment(x, o);
  if (x instanceof Identifier) return escape(x.value);
  if (Array.isArray(x) && template(x[0])) return x.reduce((all, y) => `${all} ${fragment(y, o)}`, "");
  return bind(x, o);
}

/** What in a text holds no words of its statement: comments, of which the start alone is here, strings, quoted names and dollar quotes. */
const OPAQUE = /--[^\n\r]*|\/\*|(?<![\w$])e'(?:\\[^]|''|[^'\\])*'|'(?:''|[^'])*'|"(?:""|[^"])*"|(?<![\w$])\$(\w*)\$[^]*?\$\1\$/gi;

/** A text with a space for each of those. */
function bare(text: string): string {
  let [out, from] = ["", 0];
  for (let m; (OPAQUE.lastIndex = from), (m = OPAQUE.exec(text)); ) {
    out += `${text.slice(from, m.index)} `;
    from = OPAQUE.lastIndex;
    if (m[0] !== "/*") continue;
    // Postgres's comments nest.
    const edge = /\/\*|\*\//g;
    edge.lastIndex = from;
    for (let depth = 1; depth; from = edge.lastIndex) {
      const at = edge.exec(text);
      if (!at) return out;
      depth += at[0] === "/*" ? 1 : -1;
    }
  }
  return out + text.slice(from);
}

const ENDS = /^\s*(commit|end|abort|prepare\s+transaction|rollback(?!(\s+(work|transaction))?\s+to\b))\b/i;
const BEGINS_OR_ENDS = new RegExp(`${ENDS.source}|^\\s*(begin|start\\s+transaction)\\b`, "i");

/** Whether one of a text's statements ends the transaction it is sent in, or, where there is none, begins or ends one. */
export function controls(text: string, inside: boolean): boolean {
  const control = inside ? ENDS : BEGINS_OR_ENDS;
  return bare(text)
    .split(";")
    .some((statement) => control.test(statement));
}

const fragment = (q: Template, o: Bound[]) => (q.tagged ? stringify(q, o) : q.strings[0]!);

function joined(join: Join, o: Bound[], before: string, after: string): string {
  let text = "";
  join.items.forEach((item, i) => {
    if (i > 0) text = spaced(text, fragment(join.separator, o));
    text = spaced(text, part("", item, o));
  });
  if (before && text && !/\s$/.test(before) && !/^\s/.test(text)) text = ` ${text}`;
  if (after && text && !/^\s/.test(after) && !/\s$/.test(text)) text += " ";
  return text;
}

const spaced = (a: string, b: string) => (a && b && !/\s$/.test(a) && !/^\s/.test(b) ? `${a} ${b}` : a + b);

function bind(x: unknown, o: Bound[]): string {
  const value = x instanceof Parameter ? x.value : x;
  if (value === undefined) throw generic("UNDEFINED_VALUE", "Undefined values are not allowed");
  // Sent as it is, it would be the text "[object Promise]".
  if (typeof (value as { then?: unknown } | null)?.then === "function") throw generic("NOT_A_VALUE", "A promise is not a value, and nor is a query or helper made with another client's sql: await it, or make it with this one");
  // No type of its own: the statement gives it one, as postgres.js leaves it to.
  const oid = x instanceof Parameter ? x.type : 0;
  // What a worker could not be sent, such as a Temporal date, is its text, as postgres.js writes it.
  const other = typeof value === "object" && value !== null && !(value instanceof Date || value instanceof Uint8Array || Array.isArray(value) || plain(value));
  o.push(value === null ? { oid, text: null } : oid || other ? { oid, text: serialize(value, oid, elementOf) } : { oid, value });
  return `$${o.length}`;
}

type Clause = "values" | "in" | "select" | "update" | "insert" | "call";
const CLAUSES: Record<string, Clause> = { in: "in", values: "values", select: "select", returning: "select", set: "update", distinct: "select" };
const STOPS = new Set(
  "from where on to join group order by having limit offset union intersect except using and or when then else with table grant revoke delete update case not like ilike between is exists conflict do nothing window over partition filter lateral cross inner left right full outer natural into".split(
    " ",
  ),
);

function helper(before: string, { first, rest }: Builder, o: Bound[]): string {
  const row = (r: any, names: string[]) => `(${names.map((n) => part("values", r[n], o)).join(",")})`;
  const names = (of: any): string[] => (rest.length ? rest.flat() : Object.keys(of));
  const some = (picked: string[], what: string) => {
    if (!picked.length) throw generic("NO_COLUMNS", `The ${what} helper got no columns`);
    return picked;
  };
  const values = () => {
    const rows = Array.isArray(first) && first.length > 0 && first[0] !== null && typeof first[0] === "object" && !template(first[0]);
    const picked = names(rows ? first[0] : first);
    return (rows ? (first as any[]) : [first]).map((r) => row(r, picked)).join(",");
  };
  const list = (xs: any): string => (Array.isArray(xs) ? xs.map(list).join(",") : template(xs) ? fragment(xs, o) : xs instanceof Identifier ? escape(xs.value) : escape(xs));
  const select = () => {
    if (typeof first === "string") return list([first, ...rest]);
    if (Array.isArray(first)) return list(first);
    return names(first)
      .map((n) => `${template(first[n]) ? fragment(first[n], o) : first[n] instanceof Identifier ? escape(first[n].value) : bind(first[n], o)} as ${escape(n)}`)
      .join(",");
  };
  switch (context(before)) {
    case "values":
      return values();
    case "in":
      return ((x) => (x === "()" ? "(null)" : x))(values());
    case "select":
      return select();
    case "update":
      return some(names(first), "update")
        .map((n) => `${escape(n)}=${part("values", first[n], o)}`)
        .join(",");
    case "insert": {
      if (Array.isArray(first) && first.every((x) => typeof x === "string")) return `(${list([...first, ...rest.flat()])})`;
      const picked = some(names(Array.isArray(first) ? (first[0] ?? {}) : first), "insert");
      return `(${list(picked)})values${(Array.isArray(first) ? first : [first]).map((r) => row(r, picked)).join(",")}`;
    }
    case "call":
      if (first === null || typeof first !== "object" || Array.isArray(first) || template(first)) return select();
      return names(first)
        .map((n) => `${escape(n)} => ${part("values", first[n], o)}`)
        .join(",");
    default:
      return list(typeof first === "string" ? [first, ...rest] : first);
  }
}

/** Which clause a helper stands in, read backwards from where it is. */
function context(sql: string): Clause | null {
  const words: string[] = [];
  let i = sql.length - 1;
  let depth = 0;
  while (i >= 0) {
    const c = sql[i]!;
    if (c === ")") depth++, i--;
    else if (c === "(") {
      if (depth === 0) {
        const word = previous(sql, i - 1);
        if (words.length === 0) return word === "in" || word === "values" ? word : word && !CLAUSES[word] && !STOPS.has(word) ? "call" : "select";
        return "select";
      }
      depth--, i--;
    } else if (c === "'" || c === '"') {
      const end = i;
      i--;
      while (i >= 0 && !(sql[i] === c && sql[i - 1] !== c)) sql[i] === c ? (i -= 2) : i--;
      i--;
      if (sql[i] === ".") i--;
      else if (depth === 0 && c === '"' && sql[end + 1] === "." && words.length) words[words.length - 1] = sql.slice(i + 1, end + 1) + words[words.length - 1];
      else if (depth === 0 && c === '"') words.push(sql.slice(i + 1, end + 1));
    } else if (/[a-z_0-9$]/i.test(c)) {
      const end = i + 1;
      while (i >= 0 && /[a-z_0-9$.]/i.test(sql[i]!)) i--;
      const word = depth === 0 ? sql.slice(i + 1, end).toLowerCase() : "";
      if (word && CLAUSES[word]) return CLAUSES[word]!;
      if (word === "into") return (words.length === 1 || (words.length === 3 && words[1] === "as")) && previous(sql, i) === "insert" ? "insert" : null;
      if (word && STOPS.has(word)) return null;
      if (word) words.push(word);
    } else i--;
  }
  return null;
}

function previous(sql: string, i: number): string {
  while (i >= 0 && /\s/.test(sql[i]!)) i--;
  if (sql[i] === '"') return '"';
  const end = i + 1;
  while (i >= 0 && /[a-z_0-9$.]/i.test(sql[i]!)) i--;
  return sql.slice(i + 1, end).toLowerCase();
}

export const escape = (name: string): string => `"${name.replaceAll('"', '""').replaceAll(".", '"."')}"`;

// ---------------------------------------------------------------------------------------------
// Values.

const ARRAYS: Record<number, number> = {
  16: 1000, 17: 1001, 18: 1002, 19: 1003, 20: 1016, 21: 1005, 22: 1006, 23: 1007, 24: 1008, 25: 1009, 26: 1028, 27: 1010, 28: 1011, 29: 1012, 30: 1013, 114: 199,
  142: 143, 600: 1017, 601: 1018, 602: 1019, 603: 1020, 604: 1027, 628: 629, 650: 651, 700: 1021, 701: 1022, 718: 719, 774: 775, 790: 791, 829: 1040, 869: 1041,
  1033: 1034, 1042: 1014, 1043: 1015, 1082: 1182, 1083: 1183, 1114: 1115, 1184: 1185, 1186: 1187, 1266: 1270, 1560: 1561, 1562: 1563, 1700: 1231, 1790: 2201,
  2202: 2207, 2203: 2208, 2204: 2209, 2205: 2210, 2206: 2211, 2275: 1263, 2950: 2951, 2970: 2949, 3220: 3221, 3614: 3643, 3615: 3645, 3734: 3735, 3769: 3770,
  3802: 3807, 3904: 3905, 3906: 3907, 3908: 3909, 3910: 3911, 3912: 3913, 3926: 3927,
  4451: 6150, 4532: 6151, 4533: 6152, 4534: 6153, 4535: 6155, 4536: 6157,
};
const ELEMENTS = new Map(Object.entries(ARRAYS).map(([element, array]) => [array, Number(element)]));
/** The type of an array of these, of the types every Postgres has. */
export const arrayOf = (oid: number): number | undefined => ARRAYS[oid];
/** The type of an array's elements, of the types every Postgres has; 0 for one that is no array. */
export const elementOf = (oid: number): number => ELEMENTS.get(oid) ?? 0;
const delimiter = (element: number) => (element === 603 ? ";" : ",");

const plain = (x: object) => Object.getPrototypeOf(x) === Object.prototype || Object.getPrototypeOf(x) === null;
const JSON_TYPES = [114, 3802];

/** A value as the text of a parameter of type `oid`. `element` tells an array type's own element type. */
export function serialize(x: unknown, oid: number, element: (oid: number) => number): string {
  if (JSON_TYPES.includes(oid)) return JSON.stringify(x);
  if (typeof x === "boolean" && oid === 16) return x ? "t" : "f";
  if (oid === 17 && x instanceof Uint8Array) return `\\x${Array.from(x, (b) => b.toString(16).padStart(2, "0")).join("")}`;
  const of = element(oid);
  if (of && Array.isArray(x)) return array(x, (v) => serialize(v, of, element), delimiter(of));
  return string(x);
}

function string(x: unknown): string {
  if (x instanceof Date) return x.toISOString();
  if (Array.isArray(x)) return array(x, string, ",");
  return typeof x === "object" && x !== null && plain(x) ? JSON.stringify(x) : String(x);
}

function array(xs: readonly unknown[], each: (x: unknown) => string, by: string): string {
  return `{${xs
    .map((x) => {
      if (x === undefined) throw generic("UNDEFINED_VALUE", "Undefined values are not allowed");
      if (Array.isArray(x)) return array(x, each, by);
      return x === null ? "NULL" : `"${each(x instanceof Parameter ? x.value : x).replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
    })
    .join(by)}}`;
}

/** A result's column: its name, its type, and its elements' where that is an array. */
export type Field = [name: string, oid: number, element: number];

const same = (x: string): unknown => x;

/** How a column's text is read: postgres.js's defaults, but for bytea, a Uint8Array where Node has a Buffer. */
export function reader(oid: number, element: number): (x: string) => unknown {
  if (element) {
    const each = reader(element, 0);
    return (x) => parseArray(x, each, delimiter(element));
  }
  switch (oid) {
    case 16:
      // A cast to text says true, and the wire t.
      return (x) => x[0] === "t";
    case 17:
      return (x) => Uint8Array.from(x.slice(2).match(/../g) ?? [], (b) => parseInt(b, 16));
    case 21:
    case 23:
    case 26:
    case 700:
    case 701:
      return Number;
    case 114:
    case 3802:
      return (x) => JSON.parse(x);
    case 1082:
    case 1114:
    case 1184:
      return moment;
  }
  return same;
}

const MOMENT = /^(\d{4,})-(\d\d)-(\d\d)(?: (\d\d):(\d\d):(\d\d)(?:\.(\d+))?)?(?:([+-])(\d\d)(?::(\d\d))?(?::(\d\d))?)?( BC)?$/;

/** A date or timestamp as a Date: one with no zone is read in UTC. */
function moment(x: string): unknown {
  if (x === "infinity") return Infinity;
  if (x === "-infinity") return -Infinity;
  const m = MOMENT.exec(x);
  if (!m) return new Date(x);
  const n = (i: number) => Number(m[i] ?? 0);
  const year = m[12] ? 1 - n(1) : n(1);
  const ms = m[7] ? Number(`${m[7]}00`.slice(0, 3)) : 0;
  const date = new Date(Date.UTC(2000, 0, 1));
  date.setUTCFullYear(year, n(2) - 1, n(3));
  date.setUTCHours(n(4), n(5), n(6), ms);
  if (m[8]) date.setTime(date.getTime() - (m[8] === "-" ? -1 : 1) * ((n(9) * 60 + n(10)) * 60 + n(11)) * 1000);
  return date;
}

export function parseArray(x: string, each: (x: string) => unknown, by = ","): unknown[] {
  let i = x[0] === "[" ? x.indexOf("=") + 1 : 0;
  const level = (): unknown[] => {
    const xs: unknown[] = [];
    i++;
    while (i < x.length && x[i] !== "}") {
      if (x[i] === "{") xs.push(level());
      else if (x[i] === '"') {
        let s = "";
        for (i++; x[i] !== '"'; i++) s += x[i] === "\\" ? x[++i] : x[i];
        i++;
        xs.push(each(s));
      } else {
        const start = i;
        while (x[i] !== by && x[i] !== "}") i++;
        const s = x.slice(start, i);
        xs.push(s === "NULL" ? null : each(s));
      }
      if (x[i] === by) i++;
    }
    i++;
    return xs;
  };
  return level();
}
