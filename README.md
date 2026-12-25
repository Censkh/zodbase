[![Zodbase — Your schema. Your database.](website/static/img/zodbase-social-card.png)](https://zodbase.knownquantity.net/)

[![License: MIT](https://img.shields.io/badge/license-MIT-b7a5ff.svg)](LICENSE)

**Zod schemas become typed database tables.** Validate writes, build queries with typed field bindings, and connect through database adaptors.

Zodbase is under active development and does not yet provide a stable public API.

```bash
bun add zodbase zod
```

## A small example

Define a table, insert a row, and query it with Bun's built-in SQLite driver:

```typescript
import { Database as SQLite } from "bun:sqlite";
import { z } from "zod";
import { createTable, Database, metaStore, primaryKey } from "zodbase";
import BunSqliteAdaptor from "zodbase/adaptors/bun-sqlite";

const Users = createTable({
  id: "users",
  schema: z.object({
    id: z.string().meta(metaStore([primaryKey()])),
    name: z.string(),
  }),
});

const driver = new SQLite(":memory:");
const db = new Database({ adaptor: new BunSqliteAdaptor({ driver }) });

await db.syncTable(Users);
await db.insert(Users, { id: "ada", name: "Ada" });

const { results } = await db.select(Users)
  .where(Users.$name.equals("Ada"));

console.log(results); // [{ id: "ada", name: "Ada" }]
driver.close();
```

## Composing statements

Any builder (select, insert, update or delete) is a SQL statement wherever one is taken. A select's flat projection names become the SQL column names. Combine statements with `union` and `unionAll`, and name one with `db.with(table, query)` (or `db.withRecursive`), whose selects and writes then start with `WITH table AS (query)`; `createTable` gives the named query's columns their bindings. Pass a single-column statement to `field.in()`. Use `exists(statement)` for existence predicates and `field.containsText(text)` for case-insensitive searches that treat wildcard characters literally.

Use `expression(statement, schema)` to assign a SQL expression to a column in `db.update()`. Plain values still go through the table schema. Use `db.compile()` when a composed statement needs to be interpolated into a SQL expression.

On PostgreSQL and CockroachDB, `db.with(table, db.update(…).where(…).returning())` names a write's returned rows for the statement after it, such as `db.insert(table).select(…)`, all in one statement. Use `db.batch([...])` to run independent writes atomically, in one round trip there, and `db.load(Table.$id, id)` to read rows by key together: loads started in the same tick share one `IN (…)` query.

## Keep going

- [Getting started](https://zodbase.knownquantity.net/) — installation and setup.
- [Tables and schemas](https://zodbase.knownquantity.net/tables-and-schemas/) — validation, keys, and schema synchronization.
- [Queries](https://zodbase.knownquantity.net/queries/) and [mutations](https://zodbase.knownquantity.net/mutations/) — reading and writing data.
- [Database adaptors](https://zodbase.knownquantity.net/adaptors/) — connection examples and database-specific behavior.
- [API at a glance](https://zodbase.knownquantity.net/reference/) — a hand-written overview of the public surface.

## Running tests

Use Bun 1.5.0 or newer and Docker, then run `bun run test` (or
`bun run test:compiled` for compiled Zod). The runner starts one container per
server database, shares their connection details with four isolated test-file
workers, and stops the containers when the run finishes, fails, or is interrupted.
The databases live in memory, so they need no disk and a run does not wait on it.
Every test retains its own database; schema/migration tests still create real
fresh databases rather than reusing tables or rolling back DDL.

`bun run test:runtime` skips the separate TypeScript contracts.
`ZODBASE_TEST_WORKERS=1 bun run test:runtime` runs serially with the same shared
containers for comparison; increase the worker count explicitly to benchmark it.
You can pass file paths to this command. For lightweight individual tests,
`bun test tests/select.test.ts` still works without starting all containers.

Do not enable `--concurrent`: tests within a file share mutable beforeEach state.
File-level process isolation avoids those races. CI keeps the existing Zod matrix
and runs checks, type contracts, and runtime tests alongside each other inside each
job, without sharding the suite into additional jobs.
