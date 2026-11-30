import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as zod from "zod";
import {
  asBoolean,
  avg,
  caseWhen,
  castToText,
  coalesce,
  count,
  countDistinct,
  createTable,
  currentTimestamp,
  type Database,
  exists,
  jsonElements,
  jsonValue,
  literal,
  lower,
  metaStore,
  modulo,
  notExists,
  primaryKey,
  randomUuid,
  sum,
  upper,
} from "../src";
import {
  acquireTestDatabaseContainers,
  releaseTestDatabaseContainers,
  TEST_DATABASE_FACTORIES,
  type TestDatabaseContext,
} from "./helpers/databaseContract";

beforeAll(acquireTestDatabaseContainers, 180_000);
afterAll(releaseTestDatabaseContainers, 180_000);

const People = createTable({
  id: "sql_function_people",
  schema: zod.object({
    id: zod
      .string()
      .max(64)
      .meta(metaStore([primaryKey()])),
    email: zod.string().max(200),
    team: zod.string().max(64).nullable(),
    status: zod.string().max(32),
    score: zod.number().int(),
    createdAt: zod.number().int(),
  }),
});

const Docs = createTable({
  id: "sql_function_docs",
  schema: zod.object({
    id: zod
      .string()
      .max(64)
      .meta(metaStore([primaryKey()])),
    metadata: zod.array(zod.object({ id: zod.string(), value: zod.union([zod.string(), zod.number()]) })).nullable(),
  }),
});
const Items = jsonElements(Docs.$metadata, "item", { id: zod.string().nullable(), value: zod.string().nullable() });
const DOCS = [
  {
    id: "d1",
    metadata: [
      { id: "color", value: "red" },
      { id: "size", value: 2 },
    ],
  },
  { id: "d2", metadata: [{ id: "color", value: "red" }] },
  {
    id: "d3",
    metadata: [
      { id: "color", value: "blue" },
      { id: "color", value: "red" },
    ],
  },
  { id: "d4", metadata: [{ id: "size", value: 10 }] },
  { id: "d5", metadata: null },
];

const DAY = 1000;
const ROWS = [
  { id: "a", email: "Ada@Example.com", team: "red", status: "allowed", score: 3, createdAt: 100 },
  { id: "b", email: "bob@example.com", team: "red", status: "blocked", score: 5, createdAt: 900 },
  { id: "c", email: "Cy@Example.com", team: null, status: "allowed", score: 8, createdAt: 1500 },
  { id: "d", email: "dee_1@example.com", team: "blue", status: "pending", score: 0, createdAt: 2100 },
];

const seed = async (db: Database) => {
  await db.syncTable(People);
  await db.delete(People).where(People.$id.in(ROWS.map((row) => row.id)));
  await db.insert(People, ROWS);
  await db.syncTable(Docs);
  await db.delete(Docs).where(Docs.$id.in(DOCS.map((row) => row.id)));
  await db.insert(Docs, DOCS);
};

const ids = (rows: { id: string }[]) => rows.map((row) => row.id).toSorted();

describe.each(TEST_DATABASE_FACTORIES)("SQL functions: $name ($connection)", ({ create }) => {
  let context: TestDatabaseContext;
  beforeAll(async () => {
    context = await create();
    await seed(context.db);
  });
  afterAll(async () => context?.close());

  it("compares an expression in a where, as a field compares", async () => {
    const { db } = context;
    const byEmail = (email: string) =>
      db.select(People, { id: People.$id }).where(lower(People.$email).equals(email.toLowerCase()));
    expect(ids((await byEmail("ADA@example.COM")).results)).toEqual(["a"]);
    expect(ids((await db.select(People, { id: People.$id }).where(upper(People.$team).equals(null))).results)).toEqual([
      "c",
    ]);
    expect(
      ids((await db.select(People, { id: People.$id }).where(lower(People.$team).notEquals("red"))).results),
    ).toEqual(["d"]);
    expect(
      ids(
        (await db.select(People, { id: People.$id }).where(lower(People.$email).in(["bob@example.com", "x"]))).results,
      ),
    ).toEqual(["b"]);
    expect((await db.select(People, { id: People.$id }).where(lower(People.$email).in([]))).results).toEqual([]);
    const reds = db.select(People, { email: People.$email }).where(People.$team.equals("red"));
    expect(
      ids(
        (
          await db
            .select(People, { id: People.$id })
            .where(People.$id.notEquals("x").and(lower(People.$email).notIn(reds)))
        ).results,
      ),
    ).toEqual(["a", "c", "d"]);
  });

  it("matches LIKE on an expression, escaping wildcards as a field's like does", async () => {
    const { db } = context;
    const like = (pattern: string) => db.select(People, { id: People.$id }).where(lower(People.$email).like(pattern));
    expect(ids((await like("%@example.com")).results)).toEqual(["a", "b", "c", "d"]);
    // `_` is literal once escaped, so only the address that holds one matches.
    expect(ids((await like("%\\_%")).results)).toEqual(["d"]);
    expect(() => like("ends\\")).toThrow("escape character");
  });

  it("picks a CASE branch in a projection, an order and a sum", async () => {
    const { db } = context;
    const rank = caseWhen(
      [
        [People.$status.equals("blocked"), 0],
        [People.$status.equals("allowed"), 1],
      ],
      2,
    );
    const { results } = await db
      .select(People, { id: People.$id, rank })
      .orderBy(rank, "ASC")
      .orderBy(People.$id, "ASC");
    expect(results.map((row) => [row.id, row.rank])).toEqual([
      ["b", 0],
      ["a", 1],
      ["c", 1],
      ["d", 2],
    ]);
    // Without a fallback, a row no branch takes counts as NULL.
    const [totals] = (
      await db.select(People, {
        allowed: sum(caseWhen([[People.$status.equals("allowed"), 1]], 0)),
        decided: count(caseWhen([[People.$status.notEquals("pending"), 1]])),
        rows: count(),
      })
    ).results;
    expect(totals).toEqual({ allowed: 2, decided: 3, rows: 4 });
  });

  it("groups by an expression, such as the day a row falls in", async () => {
    const { db } = context;
    const day = modulo(People.$createdAt, DAY);
    const { results } = await db
      .select(People, {
        withinDay: day,
        rows: count(),
        teams: countDistinct(People.$team),
        best: avg(People.$score),
      })
      .groupBy(day)
      .orderBy(day, "ASC");
    expect(results.map((row) => [row.withinDay, row.rows, row.teams, row.best])).toEqual([
      [100, 2, 2, 1.5],
      [500, 1, 0, 8],
      [900, 1, 1, 5],
    ]);
  });

  it("casts to text, takes the first non-NULL value and selects literals", async () => {
    const { db } = context;
    const { results } = await db
      .select(People, {
        id: People.$id,
        score: castToText(People.$score),
        team: coalesce(People.$team, "none"),
        one: literal(1),
        allowed: asBoolean(People.$status.equals("allowed")),
      })
      .where(People.$id.in(["a", "b", "c"]))
      .orderBy(People.$id, "ASC");
    expect(results.map((row) => [row.id, row.score, row.team, row.one, row.allowed])).toEqual([
      ["a", "3", "red", 1, true],
      ["b", "5", "red", 1, false],
      ["c", "8", "none", 1, true],
    ]);
  });

  it("makes random UUIDs and reads the current time from the database", async () => {
    const { db } = context;
    const { results } = await db
      .select(People, { id: People.$id, uuid: randomUuid(), now: currentTimestamp() })
      .where(People.$id.in(["a", "b"]));
    const uuids = results.map((row) => String(row.uuid));
    for (const uuid of uuids) expect(uuid).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
    expect(new Set(uuids).size).toBe(2);
    // Decoded as a date, within a day of this machine's clock.
    for (const row of results) expect(Math.abs(row.now.getTime() - Date.now())).toBeLessThan(86_400_000);
  });

  it("expands a JSON array of objects into rows to group and count", async () => {
    const { db } = context;
    const { results } = await db
      .select(Docs, { value: Items.$value, docs: countDistinct(Docs.$id) })
      .crossJoin(Items)
      .where(Items.$id.equals("size").or(Items.$id.equals("color")))
      .groupBy(Items.$id, Items.$value)
      .orderBy(Items.$value, "ASC");
    // Values read as text, numbers too; a document counts once per value however often it holds it.
    expect(results.map((row) => [row.value, row.docs])).toEqual([
      ["10", 1],
      ["2", 1],
      ["blue", 1],
      ["red", 3],
    ]);
  });

  it("finds rows by an element of their JSON array, and rows with none, a missing array included", async () => {
    const { db } = context;
    const element = (id: string, value?: string) =>
      db
        .select(Items, { id: Items.$id })
        .where(Items.$id.equals(id).and(value === undefined ? undefined : Items.$value.equals(value)));
    const docs = async (condition: Parameters<typeof exists>[0], negated = false) =>
      ids(
        (
          await db
            .select(Docs, { id: Docs.$id })
            .where(Docs.$id.notEquals("x").and(negated ? notExists(condition) : exists(condition)))
        ).results,
      );
    expect(await docs(element("color", "red"))).toEqual(["d1", "d2", "d3"]);
    expect(await docs(element("size", "10"))).toEqual(["d4"]);
    expect(await docs(element("color"), true)).toEqual(["d4", "d5"]);
  });

  it("compares a JSON column with a document as a document", async () => {
    const { db } = context;
    const matching = async (value: unknown) =>
      ids((await db.select(Docs, { id: Docs.$id }).where(jsonValue(value).equals(Docs.$metadata))).results);
    expect(await matching([{ id: "color", value: "red" }])).toEqual(["d2"]);
    expect(await matching([{ id: "color", value: "blue" }])).toEqual([]);
  });
});
