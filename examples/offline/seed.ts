// Tasks to search. Run again, it adds only those that are missing.
import { postgres } from "kybersql";
import { embed } from "./src/embed.ts";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to the database that setup.sql was loaded into");

const tasks: [owner: "ada" | "bob", title: string, visibility?: "private"][] = [
  ["ada", "Buy oat milk and bread"],
  ["ada", "Book flights to Tokyo"],
  ["bob", "Renew passport"],
  ["ada", "Call the dentist"],
  ["bob", "Pick up prescription"],
  ["bob", "Pay the electricity bill"],
  ["ada", "File tax return", "private"],
  ["bob", "Fix the leaking tap"],
  ["ada", "Do the laundry"],
  ["bob", "Plant tomatoes"],
  ["ada", "Finish slides for Monday"],
  ["bob", "Prepare for the interview", "private"],
  ["ada", "Order a birthday cake"],
  ["bob", "Sign up for the marathon"],
  ["ada", "Take the dog to the vet"],
  ["bob", "Replace the front tires"],
  ["ada", "Back up the laptop"],
  ["bob", "Visit grandma on Sunday"],
];

await using sql = postgres(url);
let added = 0;
for (const [owner, title, visibility] of tasks) {
  const rows = await sql`
    insert into tasks (owner, title, shared, embedding)
    select ${owner}, ${title}, ${visibility !== "private"}, ${embed(title)}::vector
    where not exists (select from tasks where owner = ${owner} and title = ${title})
    returning id`;
  added += rows.length;
}
console.log(`Added ${added} of ${tasks.length} tasks`);
