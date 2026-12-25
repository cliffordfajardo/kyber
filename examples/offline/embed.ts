/**
 * Where an app would run an embedding model, in the browser or on its server: words that share
 * letters in threes come out near each other, which is enough to see pgvector order them.
 */
export function embed(text: string): string {
  const v = new Array<number>(64).fill(0);
  for (const word of text.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? []) {
    const padded = `  ${word} `;
    for (let i = 0; i < padded.length - 2; i++) {
      let hash = 7;
      for (const c of padded.slice(i, i + 3)) hash = (hash * 31 + c.codePointAt(0)!) % 1_000_003;
      v[hash % 64]!++;
    }
  }
  const length = Math.hypot(...v) || 1;
  return JSON.stringify(v.map((x) => Number((x / length).toFixed(4))));
}
