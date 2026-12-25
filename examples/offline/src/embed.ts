/**
 * A stand-in for an embedding model, small enough to read and with nothing to download.
 *
 * pgvector does not mind where a vector comes from: it finds the nearest. A model learns from
 * a great deal of text which words belong together. Here a short list says so, which finds
 * "Call the dentist" for "teeth", and knows nothing of a word that is not on it.
 *
 * An app would call a model here and keep the rest: the column, the index and the query.
 */

// ---------------------------------------------------------------------------------------------
// What the "model" knows. Each topic is one dimension, and a word may belong to several.

const TOPICS = Object.entries({
  food: "food eat hungry grocery supermarket cook recipe dinner lunch breakfast snack milk bread egg coffee vegetable pasta cake",
  travel: "travel trip vacation holiday abroad flight fly airport hotel passport visa suitcase tokyo japan",
  teeth: "teeth tooth toothache dentist dental filling",
  health: "health doctor dentist medicine prescription pharmacy sick ill flu vaccine checkup pain toothache",
  fitness: "fitness fit exercise workout gym run running jog marathon yoga swim",
  money: "money pay bill rent tax invoice budget bank debt owe expense refund",
  repairs: "repair fix broken leak leaking plumber tap mechanic tool",
  cleaning: "clean cleaning tidy laundry vacuum dishes chore wash",
  garden: "garden plant flower tomato seed lawn grass",
  work: "work job office boss meeting slides presentation report deadline interview client",
  family: "family mom dad parent grandma kid children daughter son school",
  celebration: "celebrate celebration party birthday gift wedding anniversary cake",
  pets: "pet dog cat puppy kitten vet animal",
  car: "car drive tire mechanic garage engine",
  computers: "computer laptop phone password backup wifi software",
}).map(([, words]) => new Set(words.split(" ")));

const topics = (words: string[]) =>
  TOPICS.map((known) => words.filter((word) => known.has(word) || known.has(word.replace(/s$/, "")) || known.has(word.replace(/ies$/, "y"))).length);

// ---------------------------------------------------------------------------------------------
// How words are spelled. The other dimensions count letters in threes, so a task with no word on
// the list can still be found by its own words.

const DIMENSIONS = 64; // As in setup.sql: vector(64).

function spelling(words: string[]): number[] {
  const counts = new Array<number>(DIMENSIONS - TOPICS.length).fill(0);
  for (const word of words) {
    const padded = `  ${word} `;
    for (let i = 0; i < padded.length - 2; i++) {
      let hash = 7;
      for (const c of padded.slice(i, i + 3)) hash = (hash * 31 + c.codePointAt(0)!) % 1_000_003;
      counts[hash % counts.length]!++;
    }
  }
  return counts;
}

// ---------------------------------------------------------------------------------------------
// The vector. Meaning counts for more than spelling, and every vector has length one, so a long
// title is no further away than a short one.

const SPELLING = 0.4;

/** Tasks further away than this have nothing to do with the search. A property of the model: another needs its own. */
export const NEAR = 1.1;

function unit(v: number[]): number[] {
  const length = Math.hypot(...v) || 1;
  return v.map((x) => x / length);
}

/** `text` as pgvector reads it: "[0.1,0,…]". After a change to this file, embed the saved rows again. */
export function embed(text: string): string {
  const words = text.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
  const vector = unit([...unit(topics(words)), ...unit(spelling(words)).map((x) => x * SPELLING)]);
  return JSON.stringify(vector.map((x) => Number(x.toFixed(4))));
}
