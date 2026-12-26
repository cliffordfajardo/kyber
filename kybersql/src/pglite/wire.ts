// What `syncTables()` (server.ts) and a device's Postgres (index.ts) say to each other. A device is one user's
// Postgres in one browser: its tabs share it, and another user of that browser has another. A GET is answered with
// server-sent events, `Down`; a POST carries `Up` and is answered with `Answers`. Every value of a row
// is the text Postgres printed for it, so none passes through a JavaScript number or Date.

/** A table's name in both databases, `schema.name`, unquoted. */
export type TableId = string;
export type Text = string | null;

/** The served tables as the device makes them. `hash` names the whole of it. */
export interface Shape {
  hash: string;
  search_path: string;
  /** The user's TimeZone: what a day is, and the zone of a time that names none. */
  time_zone: string;
  extensions: { name: string; schema: string }[];
  /** Enums, by their quoted names. */
  enums: { schema: string; name: string; labels: string[] }[];
  tables: TableShape[];
  /** The app's own functions, domains and views, as its route names them. */
  made: Made[];
  /** What makes its triggers, last. */
  triggers: string[];
  /** Constraints and indexes, each made where the device can and left to the server where it cannot. */
  also: string[];
}

/** Something of the app's own, and what takes it away again. Where `sql` cannot be made, `or` is tried. */
export interface Made {
  schema: string;
  sql: string;
  or?: string;
  drop: string;
}

export interface TableShape {
  id: TableId;
  schema: string;
  name: string;
  columns: ColumnShape[];
  /** The primary key's columns, in its order. */
  key: string[];
  /** The columns its user may write. None: nobody adds or changes a row here. */
  writable: string[];
  deletable: boolean;
}

export interface ColumnShape {
  name: string;
  /** Its type as SQL, a domain's as the type beneath it. */
  type: string;
  /** The domain it is of, where the device has it. */
  domain?: string;
  /** Its default, its expression or its domain uses the app's own functions. */
  own?: true;
  /** Its text sorts as a language's words do, not by their bytes. */
  sorted?: true;
  notNull: boolean;
  /** SQL the device can run: the server's own, or the value it had for this user. */
  default?: string;
  /** That default is another value each time. */
  moves?: true;
  /** Its values come from a sequence, and are handed to the device ahead of time. */
  ids?: true;
  /** The server fills it in where the device leaves it null. */
  later?: true;
  /** Nobody writes it. Its expression where the device can work it out, else null. */
  generated?: string | null;
}

/** A row's table, by its place in `Shape.tables`, and its key as Postgres prints a `text[]`. */
type Gone = [table: string, key: string];
/** A row, its values in the order of its table's columns. */
type Put = [table: string, key: string, row: Text[]];

export interface Down {
  /** First where the device's tables are not these: every row it holds goes with its tables. */
  shape: Shape;
  /** Every row the user may read, unless the device already holds this result, which `tag` names. */
  rows: { put: Put[]; tag: string };
  /** One commit's changes, whichever tables they are in, or several's. */
  changes: { put: Put[]; gone: Gone[]; tag: string };
  /** Every change the device's writes made, up to this one, has been sent. */
  ack: { seq: number };
  error: { code: string };
}

/** What one local transaction did to one row. */
export interface Change {
  table: TableId;
  kind: "insert" | "update" | "delete";
  /** The row's, by its columns' names. */
  key: Record<string, string>;
  /** The write of this device's that made the row, or gave it this key, where the server may not have taken it yet. */
  needs?: number;
  /** The columns written, by name: a whole row inserted, or the columns an update changed. */
  new?: Record<string, Text>;
  /** What they were on the device: those an update changed, or the whole row deleted. */
  old?: Record<string, Text>;
}

/** One local transaction, to be one of the server's. */
export interface Write {
  seq: number;
  changes: Change[];
}

export interface Up {
  writes: Write[];
  /** How many ids the device wants, by table and column. */
  ids?: Record<TableId, Record<string, number>>;
}

export interface Answers {
  /** The last write the server has done with, taken or refused. */
  seq: number;
  /** What there is to say of those the device just sent. */
  answers: Answer[];
  ids?: Record<TableId, Record<string, string[]>>;
  /** It stopped before the rest for a reason that may pass, with this SQLSTATE. */
  retry?: string;
}

export interface Answer {
  seq: number;
  refused?: Refusal;
  /** Columns another write had changed since the device read them, and that this one went over. */
  conflicts?: { table: TableId; key: Record<string, string>; columns: Record<string, Text> }[];
}

/** Why the server refused a write: what Postgres says, less its message, which can quote rows the user may not read. */
export interface Refusal {
  /** The SQLSTATE: 42501 for a policy or a grant, 23505 for a unique value taken, 02000 for a row that is gone, 40001 for a conflict where `syncTables()` refuses them. */
  code: string;
  message: string;
  table?: string;
  column?: string;
  constraint?: string;
}

/** The headers a device sends: a cross-origin page cannot without the server's leave. */
export const DEVICE = "kybersql-device";
export const USER = "kybersql-user";
export const SHAPE = "kybersql-shape";

/** How long a stream lasts before the device is to ask again, so that a route hears again who is asking. */
export const STREAM = { ms: 15 * 60_000 };
/** How many writes a device sends at once. */
export const WRITES = 100;
