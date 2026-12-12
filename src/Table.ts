import type * as zod from "zod";
import { getMetaItem, getMetaStores, getZodTypeFields } from "zod-meta";
import { createTableBinding } from "./Bindings";
import { quoteIdentifier } from "./Escaping";
import { computed, primaryKey as primaryKeyMeta } from "./MetaTypes";
import type { SelectCondition, SingleFieldBinding, StringKeys } from "./QueryBuilder";
import { TO_SQL_SYMBOL, type ToSql } from "./Statement";
import type { BaseSchema } from "./Types";
import type { TypeToken } from "./TypeToken";

export interface TableColumnInfo {
  name: string;
  type: BaseSchema;
  sqlType?: string;
  notNull: boolean;
  primaryKey: boolean;
  foreignKey?: TableForeignKeyInfo;
  /** Whether the database computes the column (a generated column), where the adaptor reads it. */
  generated?: boolean;
}

/**
 * A table as the database holds it: its columns and its secondary indexes and unique constraints,
 * leaving out primary keys and what the engine keeps for itself (hidden columns, autoindexes).
 */
export interface SchemaTableInfo {
  name: string;
  columns: string[];
  indexes: SchemaIndexInfo[];
}

/**
 * A table as the database holds it, in the detail syncing needs: its columns as `fetchTableColumns`
 * reads them, its secondary indexes and unique constraints, and where its rows live.
 */
export interface LiveTableSchema {
  columns: TableColumnInfo[];
  indexes: LiveIndexInfo[];
  /** The table's locality clause where the database places rows (CockroachDB), as it reads it. */
  locality?: string;
}

/** An index or unique constraint as the database holds it, in the detail that tells it apart. */
export interface LiveIndexInfo extends SchemaIndexInfo {
  /** Its key columns in order, without those the engine adds itself. */
  columns: string[];
  /** Whether it indexes only the rows a condition holds for. */
  partial: boolean;
  /**
   * The definition zodbase created it from (`DatabaseAdaptor.indexDefinition`), where the database
   * keeps it: SQLite keeps an index's statement; PostgreSQL and CockroachDB, the comment zodbase
   * gives it. Undefined for an index made otherwise.
   */
  definition?: string;
}

/** What syncing a table changed: only tables it changed are reported. */
export interface TableSyncChanges {
  table: string;
  /** Whether it created the table. */
  created: boolean;
  /** The columns it added, removed or changed. */
  columns: string[];
  /** Whether it changed the table's primary key. */
  primaryKey: boolean;
  /** The indexes it created or rebuilt. */
  indexes: string[];
  /** Whether it changed where the table's rows live. */
  locality: boolean;
}

/** What syncing a table would change (`Database.planTables`), with the statements it would run. */
export interface TablePlan extends TableSyncChanges {
  statements: string[];
}

export interface SchemaIndexInfo {
  name: string;
  unique: boolean;
}

/** What a database holds that the given table definitions don't define. */
export interface SchemaDrift {
  /** Tables no definition names, with how many rows each holds. */
  tables: { name: string; rowCount: number }[];
  /** Columns of defined tables that their definition doesn't name. */
  columns: { table: string; column: string }[];
  /** Indexes and unique constraints of defined tables that their definition doesn't name. */
  indexes: { table: string; index: string; unique: boolean }[];
}

export interface TableForeignKeyInfo {
  table: string;
  field: string;
  onDelete: import("./MetaTypes").ForeignKeyAction;
  constraintName?: string;
}

export type Bindings<TValue, TName extends string = string> = {
  [K in keyof TValue]-?: K extends StringKeys<TValue> ? SingleFieldBinding<TValue, K, TName> : never;
};

export type PrefixKeys<T, P extends string> = {
  [K in keyof T as `${P}${K & string}`]: T[K];
};

export type Table<
  TValue extends zod.infer<TSchema> = any,
  TName extends string = string,
  TSchema extends BaseSchema = BaseSchema,
> = PrefixKeys<Bindings<TValue, TName>, "$"> &
  ToSql &
  Omit<TableOptions<TValue, TName, TSchema>, "id"> & {
    id: TName & ToSql;
    sourceTable?: Table;
    /** The literal rows a `values` table reads, in place of a stored table. */
    rows?: readonly Record<string, unknown>[];
    /** The JSON array column whose elements a `jsonElements` table reads, one row each. */
    jsonElements?: SingleFieldBinding;
    fields: Bindings<TValue, TName>;
    indexes: TableIndex[];
    addIndex(id: string, fields: SingleFieldBinding[], options?: TableIndexOptions): Table<TValue, TName, TSchema>;
  };

export interface TableIndexOptions {
  unique?: boolean;
  where?: SelectCondition;
  /**
   * Indexes the last column, a JSON column, by the values it holds, after the ordinary columns
   * before it, so a `contains` condition on it with equality on those reads only the rows that
   * match: an inverted index on CockroachDB. Other databases index the columns before it the
   * ordinary way, and `contains` works there without the index. It can't be unique.
   */
  inverted?: boolean;
}

export interface TableIndex extends TableIndexOptions {
  id: string;
  fields: SingleFieldBinding[];
}

export interface TableOptions<TValue extends zod.infer<TSchema>, TName extends string, TSchema extends BaseSchema> {
  id: TName;
  as?: TypeToken<TValue>;
  schema: TSchema;
  /**
   * The primary key's columns in order, for a key of more than one column. A one-column key can
   * instead mark its field with `primaryKey()`; with this option, a field marked so must be one of
   * these.
   */
  primaryKey?: readonly StringKeys<TValue>[];
}

/** The table's primary key columns in order: empty when it has none. */
export const getPrimaryKey = (table: Pick<Table, "primaryKey" | "fields">): string[] =>
  table.primaryKey
    ? table.primaryKey.map(String)
    : Object.values(table.fields as Record<string, SingleFieldBinding>)
        .filter((field) => getMetaItem(field.schema, primaryKeyMeta))
        .map((field) => String(field.key));

/** The object a `lazyTable` definition's `createTable` fills, and the proxy that stands for it. */
let lazyTableTarget: { target: object; self: object } | undefined;

export const createTable = <TValue extends zod.infer<TSchema>, TName extends string, TSchema extends BaseSchema>(
  options: TableOptions<TValue, TName, TSchema>,
): Table<TValue, TName, TSchema> => {
  const lazy = lazyTableTarget;
  lazyTableTarget = undefined;
  const fields = getZodTypeFields(options.schema);
  for (const field of fields) {
    const fieldSchema = field.schema;
    const metaStores = getMetaStores(fieldSchema);
    for (const metaStore of metaStores) {
      for (const metaItem of metaStore.itemList) {
        if (metaItem?.type.check) {
          const valid = metaItem.type.check(fieldSchema, metaItem.data);
          if (valid.success === false) {
            console.error(`[zodbase] Invalid meta '${metaItem.type.id}' for field '${field.key}': ${valid.message}`);
            //return undefined;
          }
        }
      }
    }
  }

  const marked = fields.filter((field) => getMetaItem(field.schema, primaryKeyMeta)).map((field) => String(field.key));
  if (options.primaryKey) {
    const keys = options.primaryKey.map(String);
    const known = new Set(fields.map((field) => String(field.key)));
    const unknown = keys.find((key) => !known.has(key));
    if (unknown)
      throw new Error(`[zodbase] Primary key column '${unknown}' of '${options.id}' is not one of its fields`);
    if (new Set(keys).size !== keys.length)
      throw new Error(`[zodbase] Primary key of '${options.id}' names a column more than once`);
    const outside = marked.find((key) => !keys.includes(key));
    if (outside)
      throw new Error(`[zodbase] '${outside}' of '${options.id}' is marked primaryKey() but isn't in its primaryKey`);
  } else if (marked.length > 1) {
    throw new Error(
      `[zodbase] '${options.id}' marks ${marked.join(", ")} as primaryKey(): give a key of more than one column in order with the table's primaryKey option`,
    );
  }

  const table = Object.assign(lazy?.target ?? {}, {
    ...options,
    fields: {},
    indexes: [] as TableIndex[],
    id: Object.assign(options.id, {
      [TO_SQL_SYMBOL]: () => quoteIdentifier(options.id),
    }),
    [TO_SQL_SYMBOL]: () => quoteIdentifier(options.id),
    addIndex(id: string, fields: SingleFieldBinding[], indexOptions: TableIndexOptions = {}) {
      if (indexOptions.inverted && (indexOptions.unique || fields.length < 2))
        throw new Error(`[zodbase] Inverted index '${id}' must lead with an ordinary column and can't be unique`);
      this.indexes.push({
        id,
        fields,
        ...indexOptions,
      });
      return this;
    },
  }) as any as Table<TValue, TName, TSchema>;
  // A lazy table's fields belong to the proxy its importers hold, so they compare equal to it.
  const self = (lazy?.self ?? table) as Table<TValue, TName, TSchema>;
  table.fields = createTableBinding(self) as any;
  for (const [key, field] of Object.entries(table.fields)) {
    // @ts-expect-error
    table[`$${key}`] = field;
  }
  return self;
};

/**
 * A table built on first use: `define` (which calls `createTable` and may add indexes to the
 * table it returns) runs the first time anything reads the table, rather than when the module
 * defining it loads. Building a table builds its schema, so a module of many tables otherwise
 * costs every importer all of their schemas at startup. The returned proxy is the table: its
 * fields, indexes and aliases refer to it.
 */
export const lazyTable = <TTable extends Table>(define: () => TTable): TTable => {
  const target = {} as TTable;
  let state: "pending" | "building" | "built" = "pending";
  const build = () => {
    if (state !== "pending") return;
    state = "building";
    // Saved and restored, so a table this definition reads (and builds) doesn't take its target.
    const previous = lazyTableTarget;
    lazyTableTarget = { target, self: proxy };
    try {
      if (define() !== proxy)
        throw new Error("[zodbase] A lazyTable definition must return the table its createTable made");
      state = "built";
    } catch (error) {
      state = "pending";
      throw error;
    } finally {
      lazyTableTarget = previous;
    }
  };
  const proxy: TTable = new Proxy(target, {
    get(object, key) {
      build();
      return Reflect.get(object, key, proxy);
    },
    set(object, key, value) {
      build();
      return Reflect.set(object, key, value, proxy);
    },
    has(object, key) {
      build();
      return Reflect.has(object, key);
    },
    ownKeys(object) {
      build();
      return Reflect.ownKeys(object);
    },
    getOwnPropertyDescriptor(object, key) {
      build();
      return Reflect.getOwnPropertyDescriptor(object, key);
    },
    defineProperty(object, key, descriptor) {
      build();
      return Reflect.defineProperty(object, key, descriptor);
    },
  });
  return proxy;
};

/** A distinct SQL scope for self joins and correlated subqueries. */
export const alias = <T extends Table, N extends string>(
  table: T,
  name: N,
): Table<zod.infer<T["schema"]>, N, T["schema"]> => {
  const aliased = createTable({ id: name, schema: table.schema });
  aliased.sourceTable = table.sourceTable ?? table;
  return aliased as Table<zod.infer<T["schema"]>, N, T["schema"]>;
};

/**
 * A table whose rows are `rows`, parsed by `table`'s schema, read under `table`'s name: select from
 * it, or join it, to use literal rows as a query's input (`SELECT … FROM (rows) AS name`). Like a
 * named query's table, `table` is a `createTable` of the rows' shape that is never synced.
 */
export const values = <T extends Table>(table: T, rows: readonly zod.input<T["schema"]>[]): T => {
  const parsed = rows.map((row) => (table.schema as zod.ZodType).parse(row) as Record<string, unknown>);
  const source = createTable({ id: String(table.id), schema: table.schema });
  source.rows = parsed;
  return source as unknown as T;
};

/** The computed columns of a table (`computed`), by key. */
export const computedFields = (table: Table) => {
  const fields: { key: string; options: import("./MetaTypes").ComputedOptions }[] = [];
  for (const [key, field] of Object.entries(table.fields)) {
    const meta = getMetaItem((field as { schema: zod.ZodType }).schema, computed);
    if (meta) fields.push({ key, options: meta.data });
  }
  return fields;
};

/** The columns a write sets: every column but the computed ones. */
export const writableFieldKeys = (table: Table): string[] => {
  const computedKeys = new Set(computedFields(table).map((field) => field.key));
  return Object.keys(table.fields).filter((key) => !computedKeys.has(key));
};

/** `row` with its computed columns left out, as a write sends it. */
export const withoutComputed = <TRow extends Record<string, unknown>>(table: Table, row: TRow): TRow => {
  const fields = computedFields(table);
  if (!fields.length) return row;
  const stored = { ...row };
  for (const { key } of fields) delete stored[key];
  return stored;
};

/**
 * `row` with its computed columns' values from their JavaScript rule: every one for a row being
 * written (what it says for them is ignored, as the database ignores it), or only those it lacks
 * for a row read back (`missingOnly`).
 */
export const withComputed = <TRow extends Record<string, unknown>>(
  table: Table,
  row: TRow,
  missingOnly = false,
): TRow => {
  const fields = computedFields(table);
  if (!fields.length) return row;
  const complete: Record<string, unknown> = { ...row };
  for (const { key, options } of fields)
    if (!missingOnly || complete[key] === undefined) complete[key] = options.value(complete);
  return complete as TRow;
};
