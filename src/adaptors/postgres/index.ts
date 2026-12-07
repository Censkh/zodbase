import type * as zod from "zod";
import { getMetaItem, type ZodMetaItem } from "zod-meta";
import DatabaseAdaptor, {
  type Conflict,
  type DatabaseAdaptorOptions,
  groupUpsertRows,
  type PossiblySelectedResult,
  resolveIncoming,
} from "../../DatabaseAdaptor";
import { quoteIdentifier } from "../../Escaping";
import {
  type BackfillOptions,
  backfill,
  computed,
  type ExecuteStatementEvent,
  type FieldDiffType,
  foreignKey,
  isZodRequired,
  join,
  mapSqlResult,
  monotonicTimestamp,
  normalizeForeignKeyAction,
  raw,
  sql,
  type Table,
  type TableColumnInfo,
  type TableDiff,
  valueToSql,
} from "../../index";
import {
  buildConditionSql,
  type InputOfTable,
  type SelectCondition,
  type SelectQuery,
  type SingleFieldBinding,
  type SqlResult,
  type SqlResultTimings,
  type StringKeys,
  type ValueOfTable,
} from "../../QueryBuilder";
import { isRelationalQuery } from "../../RelationalQuery";
import { SqlExpression } from "../../SqlExpression";
import { type Statement, TO_SQL_SYMBOL } from "../../Statement";
import { type LiveTableSchema, type SchemaTableInfo, type TableIndex, writableFieldKeys } from "../../Table";

type BackfillMetaItem = ZodMetaItem<BackfillOptions>;

/** The query surface shared by node-postgres and Neon WebSocket clients. */
export interface PostgresClient {
  query(text: string): PromiseLike<{ rows: any[] }>;
}
export interface PostgresPool extends PostgresClient {
  readonly totalCount: number;
  connect(): Promise<PostgresClient & { release(): void }>;
}

const getRequiredBackfillMeta = (schema: zod.Schema<any>): BackfillMetaItem | undefined => {
  if (isZodRequired(schema)) {
    return getMetaItem(schema, backfill);
  }
  return undefined;
};

const TYPE_ORDERING: Record<FieldDiffType, number> = {
  modified: 0,
  added: 1,
  removed: 2,
};

/** A row of the live column read: `information_schema.columns` with the column's keys. */
export interface PostgresColumnRow {
  table_name: string;
  column_name: string;
  data_type?: string;
  is_nullable: string | boolean;
  column_default: unknown;
  is_identity?: string;
  is_generated?: string;
  generation_expression?: string;
  is_primary_key: boolean | string;
  foreign_key_constraint_name?: string | null;
  foreign_table_name?: string | null;
  foreign_column_name?: string | null;
  delete_rule?: string | null;
}

/** A column as `fetchTableColumns` gives it, from a row of the live column read. */
export const parsePostgresColumn = (row: PostgresColumnRow): TableColumnInfo =>
  ({
    name: row.column_name,
    type: {} as any,
    sqlType: row.data_type,
    notNull: row.is_nullable === "NO" || row.is_nullable === false,
    hasDefault: row.column_default !== null,
    isIdentity: row.is_identity === "YES",
    primaryKey: row.is_primary_key === true || row.is_primary_key === "t",
    generated: row.is_generated === "ALWAYS" || Boolean(row.generation_expression),
    ...(row.foreign_table_name
      ? {
          foreignKey: {
            table: row.foreign_table_name,
            field: String(row.foreign_column_name),
            onDelete: normalizeForeignKeyAction(String(row.delete_rule)),
            constraintName: row.foreign_key_constraint_name ?? undefined,
          },
        }
      : {}),
  }) as TableColumnInfo;

/** The comment zodbase gives an index it creates starts so, followed by its definition. */
export const INDEX_DEFINITION_PREFIX = "zodbase:";

/** A row of a live index read: one of an index's key columns, in order. */
export interface LiveIndexRow {
  table_name: string;
  index_name: string;
  is_unique: boolean | string;
  is_partial: boolean | string;
  comment?: string | null;
  column_name: string | null;
}

const truthy = (value: unknown) => value === true || value === "t" || value === 1 || value === "1";

/** Adds each index of the live index read to its table in `schema`, its key columns in order. */
export const addLiveIndexes = (schema: Map<string, LiveTableSchema>, rows: readonly LiveIndexRow[]) => {
  for (const row of rows) {
    const table = schema.get(row.table_name);
    if (!table) continue;
    let index = table.indexes.find((candidate) => candidate.name === row.index_name);
    if (!index) {
      const comment = typeof row.comment === "string" ? row.comment : undefined;
      index = {
        name: row.index_name,
        unique: truthy(row.is_unique),
        columns: [],
        partial: truthy(row.is_partial),
        ...(comment?.startsWith(INDEX_DEFINITION_PREFIX)
          ? { definition: comment.slice(INDEX_DEFINITION_PREFIX.length) }
          : {}),
      };
      table.indexes.push(index);
    }
    if (row.column_name !== null) index.columns.push(row.column_name);
  }
};

export default class PostgresAdaptor<
  TDriver extends PostgresClient | PostgresPool = PostgresClient | PostgresPool,
> extends DatabaseAdaptor<TDriver> {
  override async transaction<TResult>(callback: (adaptor: DatabaseAdaptor) => Promise<TResult>): Promise<TResult> {
    if ("totalCount" in this.driver) {
      const client = await (this.driver as PostgresPool).connect();
      const Adaptor = this.constructor as new (options: DatabaseAdaptorOptions<PostgresClient>) => DatabaseAdaptor;
      const adaptor = new Adaptor(this.optionsFor(client));
      try {
        return await adaptor.transaction(callback);
      } finally {
        client.release();
      }
    }
    return super.transaction(callback);
  }

  override typeToSql(type: zod.ZodType<any>): string {
    const sqlType = super.typeToSql(type);
    // JavaScript numbers require 64-bit precision; REAL loses millisecond revisions.
    return sqlType === "REAL" ? "DOUBLE PRECISION" : sqlType;
  }

  buildJsonArrayContainsSql(fieldSql: string, value: unknown): Statement {
    return sql`${raw(fieldSql)} @> ${raw(valueToSql([value], true))}::jsonb`;
  }

  // PostgreSQL's text can't hold a NUL character, and its protocol ends a statement's text at one.
  protected override sqlText(statement: Statement): string {
    const text = super.sqlText(statement);
    if (text.includes("\0")) throw new Error("[zodbase] PostgreSQL can't store a NUL character in text");
    return text;
  }

  /** Whether this database sorts NULL as the smallest value already (CockroachDB does). */
  protected sortsNullFirst = false;

  // PostgreSQL sorts NULL as the largest value. Only a nullable column says otherwise, as an index
  // only gives rows in the order it was built for.
  override orderTermSql(columnSql: string, field: SingleFieldBinding, direction: "ASC" | "DESC"): string {
    const schema = (field.table.fields as Record<string, { schema: zod.ZodType } | undefined>)[String(field.key)]
      ?.schema;
    if (this.sortsNullFirst || !schema || isZodRequired(schema)) return super.orderTermSql(columnSql, field, direction);
    return `${columnSql} ${direction} ${direction === "ASC" ? "NULLS FIRST" : "NULLS LAST"}`;
  }

  // LIKE is case-sensitive in PostgreSQL; ILIKE matches the other databases.
  override buildPatternMatchSql(fieldSql: string, pattern: string, negate: boolean): Statement {
    return sql`${raw(fieldSql)} ${raw(negate ? "NOT ILIKE" : "ILIKE")} ${this.toLikePattern(pattern)} ESCAPE '!'`;
  }

  async execute(statement: Statement): Promise<SqlResult> {
    if (typeof statement?.[TO_SQL_SYMBOL] !== "function") {
      throw new Error("Invalid statement");
    }

    const startTimestamp = Date.now();
    const rawSql = this.sqlText(statement);

    let success = false;
    let timings: SqlResultTimings | undefined;

    try {
      const res = await this.driver.query(rawSql);
      success = true;

      timings = {
        wallTimeMs: Date.now() - startTimestamp,
      };

      return this.mapResult({
        results: res.rows,
        first: res.rows[0],
        timings: timings,
      });
    } finally {
      const event: ExecuteStatementEvent = {
        sql: rawSql,
        timings: timings ?? {
          wallTimeMs: Date.now() - startTimestamp,
        },
        success: success,
      };
      this.options.events?.onExecuteStatement?.(event);
    }
  }

  protected mapResult(value: SqlResult): SqlResult {
    return value;
  }

  protected override materializeRepeatedSubqueries = true;

  protected override supportsWritesInWith = true;

  protected override selectDialect = "postgres" as const;

  /** The table a select reads; PostgreSQL takes no index hints. */
  protected selectSource(select: SelectQuery): Statement {
    return sql`${select.table}`;
  }

  override jsonElementsSourceSql(arraySql: string, alias: string, _keys: readonly string[], joined: boolean): string {
    // A set-returning function may read the tables before it; LATERAL says so in a join.
    const source = `jsonb_array_elements(COALESCE(${arraySql}, '[]'::JSONB)) AS ${alias}(${this.quoteIdentifier("value")})`;
    return joined ? `CROSS JOIN LATERAL ${source}` : source;
  }

  override jsonElementFieldSql(alias: string, key: string): string {
    return `(${alias}.${this.quoteIdentifier("value")} ->> ${this.valueToSql(key)})`;
  }

  override buildSelectSql(select: SelectQuery, scalar = false, named = false): Statement {
    if (isRelationalQuery(select)) return this.buildRelationalSelectSql(select, scalar, named);
    return sql`SELECT ${raw(scalar ? select.fields.map((field) => this.quoteIdentifier(String(field.key))).join(", ") : this.selectFields(select.table, select.fields))}
               FROM ${this.selectSource(select)} ${
                 select.where
                   ? sql` WHERE
               ${buildConditionSql(this, select.where, true)}`
                   : raw("")
               }${
                 select.orderBy.length > 0
                   ? sql` ORDER BY
                   ${raw(
                     select.orderBy.map((order) =>
                       this.orderTermSql(
                         `${this.quoteIdentifier(String(select.table.id))}.${this.quoteIdentifier(String((order.field as SingleFieldBinding).key))}`,
                         order.field as SingleFieldBinding,
                         order.direction,
                       ),
                     ),
                   )}`
                   : raw("")
               }${raw(select.limit !== undefined ? ` LIMIT ${select.limit}` : "")}${raw(
                 select.offset !== undefined ? ` OFFSET ${select.offset}` : "",
               )}`;
  }

  async executeSelect<R>(select: SelectQuery): Promise<R> {
    if (isRelationalQuery(select)) return this.executeRelationalSelect(select) as any;
    const sql = this.buildSelectSql(select);
    return this.decodeResult(select.table, await this.execute(sql)) as any;
  }

  async executeInsert<TTable extends Table>(
    table: TTable,
    values: InputOfTable<TTable>,
    shouldReturn = false,
  ): Promise<SqlResult<ValueOfTable<TTable>, 1>> {
    const statement = sql`INSERT INTO ${table.id} (${raw(Object.keys(values as any).map(quoteIdentifier))})
                          VALUES (${raw(Object.values(values as any).map((v) => valueToSql(v, true)))})${raw(
                            shouldReturn ? ` RETURNING ${this.selectFields(table)}` : "",
                          )}`;
    if (shouldReturn) {
      return this.decodeResult(table, await this.execute(statement)) as any;
    }
    await this.execute(statement);
    return {
      first: undefined,
      results: [],
    };
  }

  async executeInsertMany<TTable extends Table>(
    table: TTable,
    values: InputOfTable<TTable>[],
    shouldReturn = false,
  ): Promise<SqlResult<ValueOfTable<TTable>, number>> {
    const statement = this.buildInsertStatement(table, values as Record<string, unknown>[], {
      returning: shouldReturn,
    });
    if (shouldReturn) {
      return this.decodeResult(table, await this.execute(statement)) as any;
    }
    await this.execute(statement);
    return {
      first: undefined,
      results: [],
    };
  }

  override buildInsertStatement(
    table: Table,
    rows: readonly Record<string, unknown>[],
    options: { returning: boolean; conflict?: Conflict },
  ): Statement {
    const columns = writableFieldKeys(table);
    const { conflict } = options;
    const onConflict = conflict ? this.onConflictSql(conflict, columns) : "";
    return sql`INSERT INTO ${table.id} (${raw(columns.map(quoteIdentifier))})
                          VALUES ${raw(this.valueTuples(rows, columns))}${raw(onConflict)}${raw(
                            options.returning ? ` RETURNING ${this.selectFields(table)}` : "",
                          )}`;
  }

  override buildUpdateStatement(
    table: Table,
    values: Record<string, unknown>,
    where: SelectCondition,
    returning: boolean,
  ): Statement {
    return this.buildUpdateSql(table, values as any, where as any, returning);
  }

  override buildDeleteStatement(table: Table, where: SelectCondition, returning = false): Statement {
    return sql`DELETE
                          FROM ${table}
                          WHERE ${buildConditionSql(this, where, true)}${raw(returning ? ` RETURNING ${this.selectFields(table)}` : "")}`;
  }

  /**
   * One simple-protocol query of every statement: PostgreSQL and CockroachDB run a query of several
   * statements as one implicit transaction, and answer with each statement's rows.
   */
  override async executeTogether(statements: readonly Statement[]): Promise<SqlResult[] | undefined> {
    if (statements.length === 1) return [await this.execute(statements[0]!)];
    const startTimestamp = Date.now();
    const rawSql = statements.map((statement) => this.sqlText(statement)).join(";\n");
    let success = false;
    let timings: SqlResultTimings | undefined;
    try {
      const response = await this.driver.query(rawSql);
      success = true;
      timings = { wallTimeMs: Date.now() - startTimestamp };
      const responses = (Array.isArray(response) ? response : [response]) as { rows?: any[] }[];
      if (responses.length !== statements.length)
        throw new Error("[zodbase] The database answered a batch with a different number of results");
      return responses.map((result) => {
        const rows = result.rows ?? [];
        return this.mapResult({ results: rows, first: rows[0], timings });
      });
    } finally {
      this.options.events?.onExecuteStatement?.({
        sql: rawSql,
        timings: timings ?? { wallTimeMs: Date.now() - startTimestamp },
        success,
      });
    }
  }

  override async describeSchema(): Promise<SchemaTableInfo[]> {
    const tables = new Map<string, SchemaTableInfo>();
    const tableResult = await this.execute(
      raw(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'",
      ),
    );
    for (const row of tableResult.results)
      tables.set(String(row.table_name), { name: String(row.table_name), columns: [], indexes: [] });
    const columnResult = await this.execute(
      raw(
        `SELECT table_name, column_name FROM information_schema.columns
         WHERE table_schema = current_schema() ${this.visibleColumnCondition} ORDER BY table_name, ordinal_position`,
      ),
    );
    for (const row of columnResult.results) tables.get(String(row.table_name))?.columns.push(String(row.column_name));
    // Unique constraints are backed by an index of the same name, except CockroachDB's
    // UNIQUE WITHOUT INDEX, so both lists are read and merged by name.
    const indexResult = await this.execute(
      raw(
        `SELECT t.relname AS table_name, i.relname AS index_name, ix.indisunique AS is_unique
         FROM pg_catalog.pg_index ix
         JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid
         JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid
         JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
         WHERE n.nspname = current_schema() AND NOT ix.indisprimary
         UNION ALL
         SELECT t.relname AS table_name, c.conname AS index_name, true AS is_unique
         FROM pg_catalog.pg_constraint c
         JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
         JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
         WHERE n.nspname = current_schema() AND c.contype = 'u'`,
      ),
    );
    for (const row of indexResult.results) {
      const table = tables.get(String(row.table_name));
      const name = String(row.index_name);
      if (!table || table.indexes.some((index) => index.name === name)) continue;
      table.indexes.push({ name, unique: row.is_unique === true || row.is_unique === "t" });
    }
    return [...tables.values()];
  }

  /** Narrows the information_schema.columns query to the columns a table's rows show. */
  protected visibleColumnCondition = "";

  /** Statements read together: in one round trip where the driver can (`executeTogether`). */
  protected async readTogether(statements: Statement[]): Promise<SqlResult[]> {
    const together = await this.executeTogether(statements);
    if (together) return together;
    const results: SqlResult[] = [];
    for (const statement of statements) results.push(await this.execute(statement));
    return results;
  }

  /** `AND <column> IN (…)` for the tables a live read is of; empty for every table. */
  protected tablesCondition(column: string, tables?: readonly Table[]): string {
    return tables ? ` AND ${column} IN (${tables.map((table) => this.valueToSql(String(table.id))).join(", ")})` : "";
  }

  // Two schema-wide reads in one round trip: every column with its key, and every index.
  override async fetchLiveSchema(tables?: readonly Table[]): Promise<Map<string, LiveTableSchema>> {
    if (tables && !tables.length) return new Map();
    const [columns, indexes] = await this.readTogether([
      raw(`
      SELECT
        c.table_name,
        c.column_name,
        c.data_type,
        c.is_nullable,
        c.column_default,
        c.is_identity,
        c.is_generated,
        pk.column_name IS NOT NULL AS is_primary_key,
        fk.constraint_name AS foreign_key_constraint_name,
        fk.foreign_table_name,
        fk.foreign_column_name,
        fk.delete_rule
      FROM information_schema.columns c
      LEFT JOIN (
        SELECT kcu.table_name, kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON tc.constraint_schema = kcu.constraint_schema
          AND tc.constraint_name = kcu.constraint_name
          AND tc.table_name = kcu.table_name
        WHERE tc.table_schema = current_schema() AND tc.constraint_type = 'PRIMARY KEY'
      ) pk ON pk.table_name = c.table_name AND pk.column_name = c.column_name
      LEFT JOIN (
        SELECT
          kcu.table_name,
          kcu.column_name,
          tc.constraint_name,
          ccu.table_name AS foreign_table_name,
          ccu.column_name AS foreign_column_name,
          rc.delete_rule
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON tc.constraint_schema = kcu.constraint_schema
          AND tc.constraint_name = kcu.constraint_name
        JOIN information_schema.constraint_column_usage ccu
          ON tc.constraint_schema = ccu.constraint_schema
          AND tc.constraint_name = ccu.constraint_name
        JOIN information_schema.referential_constraints rc
          ON tc.constraint_schema = rc.constraint_schema
          AND tc.constraint_name = rc.constraint_name
        WHERE tc.table_schema = current_schema() AND tc.constraint_type = 'FOREIGN KEY'
      ) fk ON fk.table_name = c.table_name AND fk.column_name = c.column_name
      WHERE c.table_schema = current_schema()${this.tablesCondition("c.table_name", tables)}
      ORDER BY c.table_name, c.ordinal_position`),
      raw(`
      SELECT
        t.relname AS table_name,
        i.relname AS index_name,
        ix.indisunique AS is_unique,
        ix.indpred IS NOT NULL AS is_partial,
        obj_description(i.oid, 'pg_class') AS comment,
        a.attname AS column_name
      FROM pg_catalog.pg_index ix
      JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid
      JOIN pg_catalog.pg_class t ON t.oid = ix.indrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
      CROSS JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, position)
      LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
      WHERE n.nspname = current_schema() AND NOT ix.indisprimary AND k.position <= ix.indnkeyatts${this.tablesCondition("t.relname", tables)}
      ORDER BY t.relname, i.relname, k.position`),
    ]);
    const schema = new Map<string, LiveTableSchema>();
    for (const row of columns!.results as PostgresColumnRow[]) {
      if (!schema.has(row.table_name)) schema.set(row.table_name, { columns: [], indexes: [] });
      schema.get(row.table_name)!.columns.push(parsePostgresColumn(row));
    }
    addLiveIndexes(schema, indexes!.results as LiveIndexRow[]);
    return schema;
  }

  // PostgreSQL normalises an index's predicate as it stores it, so the definition zodbase made it
  // from is kept as its comment.
  protected override indexDefinitionStatements(table: Table, index: TableIndex): Statement[] {
    return [
      raw(
        `COMMENT ON INDEX ${this.indexReference(table, index.id)} IS ${this.valueToSql(`${INDEX_DEFINITION_PREFIX}${this.indexDefinition(table, index)}`)}`,
      ),
    ];
  }

  /** How a statement names one of a table's indexes. */
  protected indexReference(_table: Table, name: string): string {
    return quoteIdentifier(name);
  }

  async executeUpdate<TTable extends Table>(
    table: TTable,
    values: Partial<InputOfTable<TTable>>,
    where: SelectCondition<ValueOfTable<TTable>>,
    shouldReturn = false,
  ): Promise<PossiblySelectedResult<ValueOfTable<TTable>>> {
    const sql = this.buildUpdateSql(table, values, where, shouldReturn);
    const result = this.decodeResult(table, await this.execute(sql)) as PossiblySelectedResult<ValueOfTable<TTable>>;
    result.selected = shouldReturn;
    return result;
  }

  async executeUpsert<TTable extends Table>(
    table: TTable,
    values: Partial<InputOfTable<TTable>>,
    conflict: Conflict,
  ): Promise<SqlResult<void, 0>> {
    const sql = this.buildUpsertSql(table, values as any, conflict);
    return this.decodeResult(table, await this.execute(sql)) as any;
  }

  override async executeUpsertMany<TTable extends Table>(
    table: TTable,
    values: Partial<InputOfTable<TTable>>[],
    conflict: Conflict,
  ): Promise<SqlResult<void, 0>> {
    for (const rows of groupUpsertRows(
      values as Record<string, unknown>[],
      conflict.fields.map((field) => String(field.key)),
    )) {
      const keys = Object.keys(rows[0]!);
      await this.execute(sql`INSERT INTO ${table.id} (${raw(keys.map(quoteIdentifier))})
                             VALUES ${raw(rows.map((row) => sql`(${raw(keys.map((key) => valueToSql(row[key], true)))})`))}${raw(
                               this.onConflictSql(conflict, keys),
                             )}`);
    }
    return { results: [], first: undefined };
  }

  async executeCount<TTable extends Table, TKey extends StringKeys<ValueOfTable<TTable>>>(
    table: TTable,
    fields: SingleFieldBinding<ValueOfTable<TTable>, TKey>[],
    where: SelectCondition<ValueOfTable<TTable>> | undefined,
  ): Promise<SqlResult<Record<TKey, number>, 1>> {
    const statement = sql`SELECT ${raw(
      fields.map((field) =>
        raw(
          `COUNT(${field.key === "*" ? "*" : `ALL ${quoteIdentifier(String(field.key))}`}) as ${quoteIdentifier(
            field.key === "*" ? "_count" : String(field.key),
          )}`,
        ),
      ),
    )}
                          FROM ${table} ${
                            where
                              ? sql`WHERE
                          ${buildConditionSql(this, where, true)}`
                              : raw("")
                          }`;
    const result = await this.execute(statement);
    return mapSqlResult(result, (row: Record<string, string | number>) =>
      Object.fromEntries(Object.entries(row).map(([key, value]) => [key, Number(value)])),
    ) as any;
  }

  async executeDelete<TTable extends Table>(
    table: TTable,
    where: SelectCondition<ValueOfTable<TTable>>,
  ): Promise<SqlResult<void, 0>> {
    return this.execute(this.buildDeleteStatement(table, where)) as any;
  }

  protected buildUpdateSql<TTable extends Table>(
    table: TTable,
    valueMap: Partial<InputOfTable<TTable>>,
    where: SelectCondition<ValueOfTable<TTable>>,
    shouldReturn = false,
  ): Statement {
    return sql`UPDATE ${table}
               SET ${raw(
                 Object.entries(valueMap).reduce((assignments, [key, value]) => {
                   if (value !== undefined) {
                     assignments.push(`${quoteIdentifier(key)} = ${this.valueToSql(value, true)}`);
                   }
                   return assignments;
                 }, [] as string[]),
               )}
               WHERE ${buildConditionSql(this, where, true)}${raw(shouldReturn ? ` RETURNING ${this.selectFields(table)}` : "")}`;
  }

  protected buildUpsertSql<TTable extends Table>(
    table: TTable,
    values: Partial<ValueOfTable<TTable>>,
    conflict: Conflict,
  ): Statement {
    return sql`INSERT INTO ${table.id} (${raw(Object.keys(values).map(quoteIdentifier))})
               VALUES (${raw(Object.values(values).map((v) => valueToSql(v, true)))})${raw(
                 this.onConflictSql(conflict, Object.keys(values)),
               )}
               RETURNING ${raw(this.selectFields(table))}`;
  }

  async processDiff(table: Table, diff: TableDiff): Promise<void> {
    let tableHasRows: boolean | undefined;
    for (const fieldDiff of diff.fields) {
      const schema = fieldDiff.field?.schema;
      // The database fills a computed column in itself.
      const addsRequiredField =
        fieldDiff.type === "added" && schema && isZodRequired(schema) && !getMetaItem(schema, computed);
      const addsRequiredConstraint =
        fieldDiff.type === "modified" &&
        fieldDiff.modifications?.some(
          (modification) => modification.type === "add-constraint" && modification.constraint === "NOT NULL",
        );
      let requiresBackfill = false;
      if (addsRequiredField) {
        tableHasRows ??= (await this.execute(sql`SELECT 1 FROM ${table} LIMIT 1`)).results.length > 0;
        requiresBackfill = tableHasRows;
      } else if (addsRequiredConstraint) {
        requiresBackfill =
          (
            await this.execute(
              sql`SELECT 1 FROM ${table}
                  WHERE ${raw(quoteIdentifier(String(fieldDiff.key)))} IS NULL LIMIT 1`,
            )
          ).results.length > 0;
      }
      if (schema && requiresBackfill) {
        const backfillMeta = getMetaItem(schema, backfill) as BackfillMetaItem | undefined;
        if (backfillMeta?.data.value === undefined || backfillMeta.data.value === null) {
          throw new Error(`[zodbase] Backfill value is required when adding required field '${fieldDiff.field?.key}'`);
        }
      }
    }

    // do removes after adds so we don't end up with 0 columns
    diff.fields = diff.fields.sort((a, b) => TYPE_ORDERING[a.type] - TYPE_ORDERING[b.type]);

    for (const fieldDiff of diff.fields) {
      const field = fieldDiff.field;
      if (fieldDiff.type === "added") {
        const schema = field?.schema;
        if (!schema) {
          continue;
        }
        const primaryKeyMeta = this.isInlinePrimaryKey(table, fieldDiff);
        const computedSql = this.computedColumnSql(table, fieldDiff.field!);
        if (computedSql) {
          await this.execute(sql`
            ALTER TABLE ${table.id}
              ADD COLUMN ${raw(quoteIdentifier(String(fieldDiff.key)))} ${raw(this.typeToSql(schema))} ${raw(computedSql)}${raw(isZodRequired(schema) ? " NOT NULL" : "")}`);
          continue;
        }

        const statement = sql`
          ALTER TABLE ${table.id}
            ADD COLUMN ${raw(quoteIdentifier(String(fieldDiff.key)))} ${raw(this.typeToSql(schema))}`;

        await this.execute(statement);

        const backfillMeta = getRequiredBackfillMeta(schema);
        if (backfillMeta) {
          const backfillValue = backfillMeta.data.value;
          if (backfillValue === undefined || backfillValue === null) {
            throw new Error(`[zodbase] Backfill value is required when adding required field '${field?.key}'`);
          }

          await this.execute(
            sql`UPDATE ${table.id}
                SET ${raw(quoteIdentifier(String(fieldDiff.key)))} = ${raw(valueToSql(backfillValue, true))}
                WHERE ${raw(quoteIdentifier(String(fieldDiff.key)))} IS NULL`,
          );
        }
        if (isZodRequired(schema)) {
          await this.execute(
            sql`ALTER TABLE ${table.id}
                ALTER COLUMN ${raw(quoteIdentifier(String(fieldDiff.key)))} SET NOT NULL`,
          );
        }
        if (primaryKeyMeta) {
          await this.addPrimaryKey(table, String(fieldDiff.key));
        }
        const foreignKeyMeta = getMetaItem(schema, foreignKey);
        if (foreignKeyMeta) {
          const constraintName = `${String(table.id)}_${String(fieldDiff.key)}_fkey`;
          await this.execute(sql`ALTER TABLE ${table.id}
              ADD CONSTRAINT ${raw(quoteIdentifier(constraintName))}
              FOREIGN KEY (${raw(quoteIdentifier(String(fieldDiff.key)))})
              REFERENCES ${foreignKeyMeta.data.field.table.id} (${foreignKeyMeta.data.field.key})
              ON DELETE ${raw((foreignKeyMeta.data.onDelete ?? "no action").toUpperCase())}`);
        }
      } else if (fieldDiff.type === "removed") {
        await this.execute(sql`ALTER TABLE ${table.id} DROP COLUMN ${raw(quoteIdentifier(String(fieldDiff.key)))}`);
      } else if (fieldDiff.type === "modified") {
        const schema = field?.schema;
        if (schema) {
          const backfillMeta = getRequiredBackfillMeta(schema);
          if (backfillMeta) {
            const backfillValue = backfillMeta.data.value;
            if (backfillValue === undefined || backfillValue === null) {
              throw new Error(`[zodbase] Backfill value is required when adding required field '${field?.key}'`);
            }

            await this.execute(
              sql`UPDATE ${table.id}
                  SET ${raw(quoteIdentifier(String(fieldDiff.key)))} = ${raw(valueToSql(backfillValue, true))}
                  WHERE ${raw(quoteIdentifier(String(fieldDiff.key)))} IS NULL`,
            );
          }

          for (const modification of fieldDiff.modifications ?? []) {
            if (modification.type === "add-constraint" || modification.type === "remove-constraint") {
              if (modification.type === "add-constraint" && modification.constraint === "PRIMARY KEY") {
                await this.addPrimaryKey(table, String(fieldDiff.key));
                continue;
              }
              if (modification.constraint !== "NOT NULL") {
                continue;
              }
              await this.execute(
                sql`ALTER TABLE ${table.id}
                    ALTER COLUMN ${raw(quoteIdentifier(String(fieldDiff.key)))} ${raw(
                      modification.type === "add-constraint" ? "SET NOT NULL" : "DROP NOT NULL",
                    )}`,
              );
            } else if (modification.type === "widen-number") {
              const column = quoteIdentifier(String(fieldDiff.key));
              await this.transaction(async (adaptor) => {
                // Read using the old wire type: Cockroach can store more precision than it sends.
                const previous = getMetaItem(schema, monotonicTimestamp)
                  ? (await adaptor.execute(sql`SELECT MAX(${raw(column)}) AS revision FROM ${table.id}`)).first
                      ?.revision
                  : undefined;
                await adaptor.execute(sql`ALTER TABLE ${table.id}
                  ALTER COLUMN ${raw(column)} TYPE DOUBLE PRECISION`);
                if (previous != null) {
                  const revision = Math.max(Date.now(), Number(previous)) + 1;
                  await adaptor.execute(sql`UPDATE ${table.id} SET ${raw(column)} =
                    GREATEST(${raw(column)} + 1, ${revision})`);
                }
              });
            } else if (modification.type === "remove-foreign-key") {
              const constraintName =
                modification.foreignKey.constraintName ?? `${String(table.id)}_${String(fieldDiff.key)}_fkey`;
              await this.execute(sql`ALTER TABLE ${table.id} DROP CONSTRAINT ${raw(quoteIdentifier(constraintName))}`);
            } else if (modification.type === "add-foreign-key") {
              const constraintName = `${String(table.id)}_${String(fieldDiff.key)}_fkey`;
              await this.execute(sql`ALTER TABLE ${table.id}
                  ADD CONSTRAINT ${raw(quoteIdentifier(constraintName))}
                  FOREIGN KEY (${raw(quoteIdentifier(String(fieldDiff.key)))})
                  REFERENCES ${raw(quoteIdentifier(modification.foreignKey.table))} (${raw(
                    quoteIdentifier(modification.foreignKey.field),
                  )})
                  ON DELETE ${raw(modification.foreignKey.onDelete.toUpperCase())}`);
            }
          }
        }
      }
    }
    if (diff.primaryKey) await this.setPrimaryKey(table, diff.primaryKey, diff.locality);
  }

  protected async addPrimaryKey(table: Table, key: string): Promise<void> {
    await this.execute(sql`ALTER TABLE ${table.id} ADD PRIMARY KEY (${raw(quoteIdentifier(key))})`);
  }

  /**
   * Makes `keys` the table's primary key, in order. The old constraint is replaced in the same
   * statement, so CockroachDB keeps no unique index of the old key (as ALTER PRIMARY KEY would).
   */
  protected async setPrimaryKey(table: Table, keys: string[], _locality?: string): Promise<void> {
    const { results } = await this.execute(sql`
      SELECT constraint_name FROM information_schema.table_constraints
      WHERE table_name = ${String(table.id)} AND table_schema = current_schema() AND constraint_type = 'PRIMARY KEY'`);
    const current = (results[0] as { constraint_name?: string } | undefined)?.constraint_name;
    const name = current ?? `${String(table.id)}_pkey`;
    const columns = raw(keys.map((key) => quoteIdentifier(key)).join(", "));
    await this.execute(
      current
        ? sql`ALTER TABLE ${table.id} DROP CONSTRAINT ${raw(quoteIdentifier(current))}, ADD CONSTRAINT ${raw(quoteIdentifier(name))} PRIMARY KEY (${columns})`
        : sql`ALTER TABLE ${table.id} ADD CONSTRAINT ${raw(quoteIdentifier(name))} PRIMARY KEY (${columns})`,
    );
  }

  createIndexStatement(table: Table, index: TableIndex): Statement {
    return sql`CREATE ${raw(index.unique ? "UNIQUE " : "")}INDEX IF NOT EXISTS ${raw(quoteIdentifier(index.id))}
      ON ${table.id} ${this.indexKeysSql(index)}`;
  }

  protected indexKeysSql(index: TableIndex): Statement {
    const columns = raw(
      this.indexKeyFields(index)
        .map((field) => quoteIdentifier(String(field.key)))
        .join(", "),
    );
    const predicate = index.where
      ? sql` WHERE ${buildConditionSql(this, index.where, { doubleQuote: true, includeTable: false })}`
      : raw("");
    return sql`(${columns})${predicate}`;
  }

  /**
   * One statement per set of columns the rows change, joining the rows to the table on their key:
   * `UPDATE t SET c = v.c FROM (VALUES …) AS v (k, c) WHERE t.k = v.k`. The database finds and
   * writes them together, where statements of their own each wait on their own row (on CockroachDB,
   * a write's consensus in its region). The values are cast to their columns' types, which a
   * VALUES list doesn't carry.
   */
  async executeUpdateMany<
    TTable extends Table,
    TValue extends Partial<InputOfTable<TTable>> & zod.ZodRawShape,
    TKey extends StringKeys<ValueOfTable<TTable>>,
  >(
    table: TTable,
    values: TValue[],
    fields: readonly SingleFieldBinding<TValue, TKey>[],
    where?: SelectCondition,
  ): Promise<SqlResult<void, 0>> {
    const startTimestamp = Date.now();
    const keys = fields.map((field) => String(field.key));
    const tableFields = table.fields as Record<string, { schema: zod.ZodType }>;
    const cast = (column: string) => `v.${quoteIdentifier(column)}::${this.typeToSql(tableFields[column]!.schema)}`;
    const rows = values.map((value) =>
      Object.fromEntries(Object.entries(value as Record<string, unknown>).filter(([, item]) => item !== undefined)),
    );
    // incoming(field) is the joined row's value.
    const condition =
      where && resolveIncoming(where, (field) => new SqlExpression(() => cast(String(field.key)), field.schema));
    for (const group of groupUpsertRows(rows, keys)) {
      const columns = Object.keys(group[0]!).filter((column) => !keys.includes(column));
      if (!columns.length) continue;
      const names = [...keys, ...columns];
      await this.execute(
        sql`UPDATE ${table} SET ${raw(columns.map((column) => `${quoteIdentifier(column)} = ${cast(column)}`).join(", "))}
            FROM (VALUES ${raw(group.map((row) => `(${names.map((name) => this.valueToSql(row[name], true)).join(", ")})`).join(", "))})
              AS v (${raw(names.map(quoteIdentifier).join(", "))})
            WHERE ${raw(keys.map((key) => `${quoteIdentifier(String(table.id))}.${quoteIdentifier(key)} = ${cast(key)}`).join(" AND "))}${
              condition ? sql` AND ${buildConditionSql(this, condition, true)}` : raw("")
            }`,
      );
    }
    return {
      results: [],
      first: undefined,
      timings: {
        wallTimeMs: Date.now() - startTimestamp,
      },
    };
  }

  override createTableStatement(table: Table, name?: string): Statement {
    return this.createTableDefinition(table, name);
  }

  protected createTableDefinition(
    table: Table,
    name?: string,
    entries: readonly Statement[] = [],
    ifNotExists = true,
  ): Statement {
    const constraint = this.primaryKeyConstraintSql(table);
    return sql`CREATE TABLE ${raw(ifNotExists ? "IF NOT EXISTS " : "")}${raw(quoteIdentifier(name ?? String(table.id)))}
                          (
                            ${join(
                              Object.values(table.fields)
                                .map((field) => {
                                  const schema = field.schema;
                                  const foreignKeyMeta = getMetaItem(schema, foreignKey);
                                  //const autoIncrementMeta = getMetaItem(schema, autoIncrement);
                                  return raw(
                                    [
                                      quoteIdentifier(String(field.key)),
                                      this.typeToSql(schema),
                                      this.computedColumnSql(table, field),
                                      this.isInlinePrimaryKey(table, field) ? "PRIMARY KEY" : "",
                                      isZodRequired(schema) ? "NOT NULL" : "",
                                      foreignKeyMeta
                                        ? `REFERENCES ${quoteIdentifier(String(foreignKeyMeta.data.field.table.id))} (${quoteIdentifier(String(foreignKeyMeta.data.field.key))}) ON DELETE ${(foreignKeyMeta.data.onDelete ?? "no action").toUpperCase()}`
                                        : "",
                                    ]
                                      .filter(Boolean)
                                      .join(" "),
                                  );
                                })
                                .concat(constraint ? [raw(constraint)] : [], entries),
                              ", ",
                            )}
                          )`;
  }
}
