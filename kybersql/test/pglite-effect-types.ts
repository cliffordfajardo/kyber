// The types Effect has codecs for, for pglite-effect.test.ts, which holds a device's reading of them to @effect/sql-pg's. The same
// table as effect.test.ts's, so that Kyber's own test stays as it is.

/** A value as the tests compare it: an Invalid Date, which no Date equals, as a word. */
export function comparable(value: unknown): unknown {
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? "Invalid Date" : value;
  if (Array.isArray(value)) return value.map(comparable);
  if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return value;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value)) Object.defineProperty(out, k, { value: comparable(v), enumerable: true, writable: true, configurable: true });
  return Object.setPrototypeOf(out, Object.getPrototypeOf(value));
}

/** Expressions of every type Effect has a codec for, each at the values its text is hardest to read at. */
export const EXPRESSIONS = [
  "true", "false", "1::int2", "'-32768'::int2", "7::int4", "'-2147483648'::int4", "7::int8", "9223372036854775807::int8", "'-9223372036854775808'::int8", "4294967295::oid",
  "1.5::float4", "0.1::float4", "'NaN'::float4", "'-0'::float4", "'Infinity'::float4", "3.4028235e38::float4", "'-Infinity'::float8", "0.1::float8", "5e-324::float8", "'-0'::float8", "1.7976931348623157e308::float8",
  "1.50::numeric", "'NaN'::numeric", "'Infinity'::numeric", "'-Infinity'::numeric", "-0.00001::numeric", "1e30::numeric", "0.000::numeric",
  "'ab'::text", "'ab  '::char(5)", "'ab'::varchar", "'ab'::name", "'a'::\"char\"", "E'\\u00e9 \\u2603 ''q'' \"d\" \\\\'::text", "''::text",
  "'{\"a\":1.00,\"b\":[1,2],\"c\":null}'::json", "'\"s\"'::json", "'null'::json", "'{\"a\": 1.00}'::jsonb", "'123456789012345678901'::jsonb", "'[]'::jsonb",
  "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", "'192.168.0.1/24'::inet", "'::ffff:1.2.3.4'::inet", "'2001:db8:0:0:1:0:0:1'::inet", "'::'::inet", "'fe80::1/64'::inet", "'10.0.0.0/8'::cidr",
  "'2026-12-15'::date", "'infinity'::date", "'-infinity'::date", "'0001-01-01 BC'::date", "'0002-01-01 BC'::date", "'4713-01-01 BC'::date", "'5874897-12-31'::date", "'0099-01-01'::date", "'10000-01-01'::date",
  "'10:00:00.123456'::time", "'24:00'::time", "'00:00'::time", "'23:59:59.999999'::time",
  "'10:00:00.5+02'::timetz", "'10:00:00+05:30'::timetz", "'10:00:00.123-00:00:30'::timetz", "'00:00:00+15:59'::timetz", "'12:00:00.010-12'::timetz",
  "'2026-12-15 10:00:00.123456'::timestamp", "'infinity'::timestamp", "'-infinity'::timestamp", "'0001-01-01 BC'::timestamp", "'0002-01-01 10:00 BC'::timestamp",
  "'1999-12-31 23:59:59.9995'::timestamp", "'2000-01-01 00:00:00.0005'::timestamp", "'1969-12-31 23:59:59.9995'::timestamp", "'2026-01-01 00:00:00.9999'::timestamp", "'10000-01-01'::timestamp", "'294276-12-31 23:59:59'::timestamp",
  "'2026-12-15 10:00:00.123456+02'::timestamptz", "'-infinity'::timestamptz", "'1800-01-01 00:00'::timestamptz", "'0001-01-01 00:00:00+00 BC'::timestamptz", "'1999-12-31 23:59:59.9995+00'::timestamptz",
  "'1 year 2 mons 3 days 04:05:06.789'::interval", "'-1 day'::interval", "'1 microsecond'::interval", "'-1 years -2 mons +3 days -04:05:06.5'::interval",
  "'2000000000:00:54.775807'::interval", "'-178000000 years'::interval", "'1 day -00:00:01'::interval", "'0'::interval",
  "'\\x00ff'::bytea", "'\\x'::bytea", "decode('5c2700ff22', 'hex')",
  "'{1,NULL,3}'::int4[]", "'{\"a b\",\"c\\\\\\\"d\",NULL,\"NULL\",\"\"}'::text[]", "'{}'::int4[]", "'{7,-9223372036854775808}'::int8[]", "'{2026-12-15,infinity}'::date[]",
  "array['2026-12-15 10:00+00'::timestamptz, 'infinity']", "'{1.50,NaN}'::numeric[]", "'{t,f,NULL}'::bool[]", "'{\"{\\\"a\\\":1}\"}'::json[]", "'{\\\\x00ff}'::bytea[]",
  "'{\"1 day\",NULL}'::interval[]", "'{10:00}'::time[]", "'{\"(1,5]\",empty}'::int4range[]", "'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'::uuid[]", "'{\" x \",\"{y}\"}'::varchar[]",
  "'{1.5,NaN}'::float4[]", "'{NaN,-Infinity,-0}'::float8[]", "'{4294967295}'::oid[]", "'{abc}'::name[]", "'{\"10:00+02\"}'::timetz[]", "'{1.2.3.4,::1}'::inet[]", "'{\"{\\\"k\\\": [1]}\"}'::jsonb[]",
  "'{1,2}'::int2[]", "'{10.0.0.0/8}'::cidr[]", "'{\"2026-12-15 10:00\",-infinity}'::timestamp[]", "'{ab}'::char(3)[]",
  "'[1,5)'::int4range", "'empty'::int4range", "'(,5)'::int4range", "'[1,)'::int4range", "'(,)'::int4range", "'[2026-01-01,infinity)'::daterange",
  "'[\"2026-01-01 10:00+00\",)'::tstzrange", "'[1.5,2.5]'::numrange", "'[1,10)'::int8range", "'[\"2026-01-01 10:00\",\"2026-01-02 10:00.5\")'::tsrange",
  "'{[1,3),[5,7)}'::int4multirange", "'{}'::int4multirange", "'{[\"2026-01-01 10:00\",\"2026-01-02 10:00\")}'::tsmultirange", "'{[1.5,2)}'::nummultirange",
  "'{[2026-01-01,2026-02-01)}'::datemultirange", "'{[1,3)}'::int8multirange", "'{[\"2026-01-01 10:00+00\",)}'::tstzmultirange",
  "'happy'::mood", "array['happy']::mood[] = array['happy']::mood[]", "3::posint", "'<a/>'::xml",
];
