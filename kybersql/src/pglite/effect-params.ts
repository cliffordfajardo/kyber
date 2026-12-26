// A parameter as @effect/sql-pg binds it, so that a statement means on a device what it means on a server. That client gives
// every value but a string a type of its own, and sends it in the binary format. Here each keeps that type and goes as text.
// src/effect-values.ts is the other way: Postgres's text as the value Effect's codec makes of it.
import { arrayOf, type Bound, elementOf } from "./sql.ts";

const [BOOL, BYTEA, INT8, INT4, TEXT, JSON_, FLOAT8, DATE, TIME, TIMESTAMPTZ, INTERVAL, JSONB] = [16, 17, 20, 23, 25, 114, 701, 1082, 1083, 1184, 1186, 3802];

/** What `PgTypes.uuid(…)` and its like make: a value with its type named. */
const PARAMETER = "~@effect/sql-pg/PgTypes/Parameter";

const has = (x: object, ...names: string[]) => names.every((name) => Object.hasOwn(x, name));
const isInterval = (x: object) => Reflect.ownKeys(x).length === 3 && has(x, "months", "days", "microseconds");

/** The type @effect/sql-pg gives a value, and the value. A string and a null have none, and the statement gives them one. */
function typed(x: any): { oid: number; value: any } {
  switch (typeof x) {
    case "string":
      return { oid: 0, value: x };
    case "boolean":
      return { oid: BOOL, value: x };
    case "bigint":
      return { oid: INT8, value: x };
    case "number":
      return { oid: !Number.isSafeInteger(x) ? FLOAT8 : x >= -(2 ** 31) && x < 2 ** 31 ? INT4 : INT8, value: x };
    case "undefined":
      return { oid: 0, value: null };
    case "object":
      if (x === null || x[PARAMETER] === PARAMETER) return x ?? { oid: 0, value: null };
      if (x instanceof Date) return { oid: TIMESTAMPTZ, value: x };
      if (x instanceof Uint8Array || x instanceof Int8Array) return { oid: BYTEA, value: x };
      if (isInterval(x)) return { oid: INTERVAL, value: x };
  }
  throw new TypeError(`Cannot infer a PostgreSQL type for ${String(x)}: JSON goes as JSON.stringify(value)`);
}

/** The type of an array, by its elements', which have to be of one. */
function typedArray(xs: readonly unknown[]): { oid: number; value: unknown[] } {
  const elements = xs.map((x) => {
    if (Array.isArray(x)) throw new TypeError("Nested array parameters are not supported");
    return typed(x);
  });
  const value = elements.map((e) => e.value);
  const oids = new Set(elements.filter((e) => e.value !== null || e.oid).map((e) => e.oid));
  // Beside a value typed as text, a string is text.
  if (oids.has(TEXT)) oids.delete(0);
  const [oid = 0, other] = oids;
  if (other !== undefined) throw new TypeError("Array parameter elements must have the same inferred type");
  const array = oid && arrayOf(oid);
  if (array === undefined) throw new TypeError(`No array type is known for elements of type ${oid}`);
  return { oid: array, value };
}

const quoted = (text: string) => `"${text.replace(/[\\"]/g, "\\$&")}"`;
const two = (n: bigint) => String(n).padStart(2, "0");

/** A date, or an instant, with its year as Postgres writes it: ISO's year 0 is 1 BC, and one after 9999 has no sign. */
function dated(iso: string): string {
  const [, year, rest] = /^([+-]?\d{4,})(-.*)$/.exec(iso) ?? [];
  const n = Number(year);
  if (year === undefined || (n > 0 && !/^[+-]/.test(year))) return iso;
  return n > 0 ? `${n}${rest}` : `${String(1 - n).padStart(4, "0")}${rest} BC`;
}

/** An instant in milliseconds, to its microsecond, which a Date does not hold. */
function instant(ms: number): string {
  if (Math.abs(ms) === Infinity) return ms > 0 ? "infinity" : "-infinity";
  const micros = Math.trunc(ms * 1000);
  const whole = Math.floor(micros / 1000);
  return dated(new Date(whole).toISOString().replace("Z", `${String(micros - whole * 1000).padStart(3, "0")}Z`));
}

/** The ranges whose bounds are written as instants or as dates are, and their multiranges. */
const BOUNDS: Record<number, number> = { 3908: TIMESTAMPTZ, 3910: TIMESTAMPTZ, 4533: TIMESTAMPTZ, 4534: TIMESTAMPTZ, 3912: DATE, 4535: DATE };

/** A value of a type as Postgres's text. */
function textOf(x: any, oid: number): string {
  if (oid === JSON_ || oid === JSONB) return JSON.stringify(x);
  if (Array.isArray(x)) {
    const element = elementOf(oid);
    // Only a multirange is a list and no array, and its ranges stand unquoted.
    const each = (v: unknown) => (v === null || v === undefined ? "NULL" : oid && !element ? textOf(v, oid) : quoted(textOf(v, element)));
    return `{${x.map(each).join(",")}}`;
  }
  if (x instanceof Date) return instant(x.getTime());
  if (x instanceof Uint8Array || x instanceof Int8Array) return `\\x${Array.from(x, (b) => (b & 255).toString(16).padStart(2, "0")).join("")}`;
  if (typeof x === "number" && (oid === 1114 || oid === TIMESTAMPTZ)) return instant(x);
  if (typeof x === "string" && oid === DATE) return dated(x);
  if (typeof x === "bigint" && oid === TIME) return `${two(x / 3_600_000_000n)}:${two((x / 60_000_000n) % 60n)}:${two((x / 1_000_000n) % 60n)}.${String(x % 1_000_000n).padStart(6, "0")}`;
  if (typeof x === "object" && isInterval(x)) return `${x.months} months ${x.days} days ${x.microseconds} microseconds`;
  if (typeof x === "object" && has(x, "lower", "upper", "lowerInclusive", "upperInclusive")) {
    const bound = (v: unknown) => (v === null ? "" : quoted(textOf(v, BOUNDS[oid] ?? 0)));
    return x.empty ? "empty" : `${x.lowerInclusive ? "[" : "("}${bound(x.lower)},${bound(x.upper)}${x.upperInclusive ? "]" : ")"}`;
  }
  if (typeof x === "object") throw new TypeError(`Cannot write ${JSON.stringify(x)} as a value of type ${oid}`);
  return Object.is(x, -0) ? "-0" : String(x);
}

/** Whether a value, or one in a list, has its type named, and so may be none of that type's. */
export const isNamed = (x: any): boolean => (Array.isArray(x) ? x.some(isNamed) : x?.[PARAMETER] === PARAMETER);

export function boundAs(x: unknown): Bound {
  const { oid, value } = Array.isArray(x) ? typedArray(x) : typed(x);
  if (value === undefined) throw new TypeError("A value whose type is named is not undefined: a NULL is null");
  return { oid, text: value === null ? null : textOf(value, oid) };
}
