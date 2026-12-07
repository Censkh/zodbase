import * as zod from "zod";
import { backfill, createTable, foreignKey, metaStore, primaryKey, raw, sql } from "../src";
import {
  acquireCockroachTestContainer,
  releaseCockroachTestContainer,
  TEST_DATABASE_FACTORIES,
  type TestDatabaseContext,
} from "./helpers/databaseContract";

beforeAll(acquireCockroachTestContainer, 180_000);
afterAll(releaseCockroachTestContainer, 180_000);

const cockroachFactory = TEST_DATABASE_FACTORIES.find(({ name }) => name === "cockroach")!;
const withBackfill = <TSchema extends zod.ZodType>(schema: TSchema, value: unknown): TSchema =>
  schema.meta(metaStore([backfill({ value })]));

describe("CockroachDB schema synchronization contract", () => {
  let context: TestDatabaseContext;

  beforeEach(async () => {
    context = await cockroachFactory.create();
  });

  afterEach(async () => {
    await context?.close();
  });

  it("discovers named primary constraints and ignores hidden rowid columns", async () => {
    const PrimaryTable = createTable({
      id: "cockroach_primary_people",
      schema: zod.object({
        id: zod.string().meta(metaStore([primaryKey()])),
        name: zod.string(),
      }),
    });
    const RowIdTable = createTable({
      id: "cockroach_rowid_people",
      schema: zod.object({ name: zod.string() }),
    });

    await context.db.syncTable(PrimaryTable);
    await context.db.syncTable(PrimaryTable);
    await context.db.syncTable(RowIdTable);
    await context.db.syncTable(RowIdTable);

    await context.db.insert(PrimaryTable, { id: "1", name: "Ada" });
    await context.db.insert(RowIdTable, { name: "Grace" });
    expect((await context.db.select(PrimaryTable)).first).toEqual({ id: "1", name: "Ada" });
    expect((await context.db.select(RowIdTable)).first).toEqual({ name: "Grace" });

    expect(
      (
        await context.db.execute(sql`
          SHOW CONSTRAINTS FROM "cockroach_primary_people"
        `)
      ).results,
    ).toContainEqual(expect.objectContaining({ constraint_type: "PRIMARY KEY" }));
  }, 30_000);

  it("replaces a primary key with a composite one without keeping the old key as a unique index", async () => {
    const single = createTable({
      id: "cockroach_rekeyed",
      schema: zod.object({ id: zod.string().meta(metaStore([primaryKey()])), region: zod.string() }),
    });
    await context.db.syncTable(single);
    await context.db.insert(single, { id: "1", region: "eu" });
    await context.db.syncTable(
      createTable({ id: "cockroach_rekeyed", schema: single.schema, primaryKey: ["region", "id"] }),
    );

    const indexes = (await context.db.execute(sql`SHOW INDEXES FROM "cockroach_rekeyed"`)).results as {
      index_name: string;
      non_unique: boolean;
      column_name: string;
      implicit: boolean;
      storing: boolean;
    }[];
    // ALTER PRIMARY KEY would have kept a unique index on "id", and with it a check on every insert.
    expect(indexes.filter((index) => !index.non_unique).map((index) => index.index_name)).toEqual([
      "cockroach_rekeyed_pkey",
      "cockroach_rekeyed_pkey",
    ]);
    expect(
      indexes
        .filter((index) => index.index_name === "cockroach_rekeyed_pkey" && !index.storing)
        .map((index) => index.column_name),
    ).toEqual(["region", "id"]);
  }, 30_000);

  it("applies backfilled nullability changes and partial indexes idempotently", async () => {
    const InitialTable = createTable({
      id: "cockroach_schema_people",
      schema: zod.object({ id: zod.string(), email: zod.string().nullable(), obsolete: zod.string() }),
    });
    await context.db.syncTable(InitialTable);
    await context.db.insert(InitialTable, { id: "1", email: null, obsolete: "remove" });

    const UpdatedTable = createTable({
      id: "cockroach_schema_people",
      schema: zod.object({
        id: zod.string(),
        email: withBackfill(zod.string(), "unknown@example.com"),
        role: withBackfill(zod.string(), "user"),
      }),
    });
    UpdatedTable.addIndex("cockroach_email_partial", [UpdatedTable.$email], {
      unique: true,
      where: UpdatedTable.$email.notEquals(null),
    });

    await context.db.syncTable(UpdatedTable);
    await context.db.syncTable(UpdatedTable);

    expect((await context.db.select(UpdatedTable)).first).toEqual({
      id: "1",
      email: "unknown@example.com",
      role: "user",
    });
    expect(
      (
        await context.db.execute(sql`
          SHOW INDEX FROM "cockroach_schema_people"
        `)
      ).results.filter((row) => row.index_name === "cockroach_email_partial" && !row.storing),
    ).toHaveLength(1);
  }, 30_000);

  it("builds an inverted index that a contains condition reads, once, whether made with its table or later", async () => {
    const define = () => {
      const table = createTable({
        id: "cockroach_tagged",
        schema: zod.object({ id: zod.string(), projectId: zod.string(), tags: zod.array(zod.string()) }),
      });
      table.addIndex("cockroach_tagged_project_tags", [table.$projectId, table.$tags], { inverted: true });
      return table;
    };
    const plain = createTable({ id: "cockroach_tagged", schema: define().schema });
    for (const first of [define(), plain]) {
      await context.db.execute(sql`DROP TABLE IF EXISTS "cockroach_tagged"`);
      await context.db.syncTables([first]);
      const Tagged = define();
      await context.db.syncTables([Tagged]);
      // Read back as the index it declared, so syncing again changes nothing.
      expect(await context.db.syncTables([Tagged])).toEqual([]);
      for (let row = 0; row < 50; row++)
        await context.db.insert(Tagged, {
          id: String(row),
          projectId: row % 2 ? "a" : "b",
          tags: row === 7 ? ["rare"] : ["common"],
        });
      const query = context.db
        .select(Tagged, { id: Tagged.$id })
        .where(Tagged.$projectId.equals("a").and(Tagged.$tags.contains("rare")));
      expect((await query).results).toEqual([{ id: "7" }]);
      // The statement `contains` builds there (PostgresAdaptor.buildJsonArrayContainsSql).
      const plan = (
        await context.db.execute(
          raw(`EXPLAIN SELECT id FROM cockroach_tagged WHERE "projectId" = 'a' AND tags @> '["rare"]'::jsonb`),
        )
      ).results
        .map((row) => String((row as { info: string }).info))
        .join("\n");
      expect(plan).toContain("cockroach_tagged@cockroach_tagged_project_tags");
      const { results: kinds } = await context.db.execute(
        raw(
          "SELECT am.amname AS method FROM pg_class c JOIN pg_am am ON am.oid = c.relam WHERE c.relname = 'cockroach_tagged_project_tags'",
        ),
      );
      expect(kinds).toEqual([{ method: "inverted" }]);
    }
  }, 60_000);

  it("migrates an existing table to a cascading foreign key", async () => {
    const ParentTable = createTable({
      id: "cockroach_fk_parents",
      schema: zod.object({ id: zod.string().meta(metaStore([primaryKey()])) }),
    });
    const InitialChildTable = createTable({
      id: "cockroach_fk_children",
      schema: zod.object({
        id: zod.string().meta(metaStore([primaryKey()])),
        parentId: zod.string(),
      }),
    });
    await context.db.syncTable(ParentTable);
    await context.db.syncTable(InitialChildTable);
    await context.db.insert(ParentTable, { id: "parent" });
    await context.db.insert(InitialChildTable, { id: "child", parentId: "parent" });

    const ChildTable = createTable({
      id: "cockroach_fk_children",
      schema: zod.object({
        id: zod.string().meta(metaStore([primaryKey()])),
        parentId: zod.string().meta(metaStore([foreignKey({ field: ParentTable.$id, onDelete: "cascade" })])),
      }),
    });
    await context.db.syncTable(ChildTable);
    await context.db.syncTable(ChildTable);
    await context.db.delete(ParentTable).where(ParentTable.$id.equals("parent"));

    expect((await context.db.select(ChildTable)).results).toEqual([]);
  }, 30_000);
});
