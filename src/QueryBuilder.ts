import type * as zod from "zod";
import type DatabaseAdaptor from "./DatabaseAdaptor";
//import {Table} from "src/zodbase/index.ts";
/*export class QueryBuilder<T> {
  where(field: keyof T): this {
    return this;
  }
}

export const query = <T extends object>(table: Table<T>) => QueryBuilder<T> => {

}
*/
import { join, type OrderDirection, raw, sql, type Table } from "./index";
import { type Compilable, isCompilable, toQueryStatement, type WithClause } from "./QueryStatement";
import type { IncomingValue } from "./SqlExpression";
import { SqlExpression } from "./SqlExpression";
import { type Statement, TO_SQL_SYMBOL, type ToSql } from "./Statement";

export const SELECT_QUERY = Symbol("selectQuery");

/** A SELECT usable as one SQL value; only single-column projections qualify. */
export interface ScalarSubquery<T> {
  readonly [SELECT_QUERY]: { query: SelectQuery; value: T };
}
type IsUnion<T, U = T> = T extends U ? ([U] extends [T] ? false : true) : never;
type ScalarValue<T> = ScalarSubquery<
  true extends IsUnion<keyof T> ? { readonly multipleColumns: unique symbol } : T[keyof T]
>;

export type InsertValues<TTable extends Table> = {
  [K in keyof InputOfTable<TTable>]: InputOfTable<TTable>[K] | ScalarSubquery<InputOfTable<TTable>[K]>;
};

export type UpdateValues<TTable extends Table> = {
  [K in keyof InputOfTable<TTable>]?:
    | InputOfTable<TTable>[K]
    | SqlExpression<zod.ZodType<ValueOfTable<TTable>[K & keyof ValueOfTable<TTable>]>>
    | FieldReference<ValueOfTable<TTable>[K & keyof ValueOfTable<TTable>]>;
};

export type StringKeys<T> = {
  [K in keyof T]-?: K extends string ? K : never;
}[keyof T];

export type BindingKeys<TValue> = "*" | StringKeys<TValue>;

export interface BaseFieldBinding<TValue, TKey extends BindingKeys<TValue>, TName extends string = string>
  extends ToSql {
  key: TKey & ToSql;
  table: Table<TValue, TName, zod.ZodType<TValue>>;
  schema: zod.ZodType;
}

export interface AllFieldsBinding<TValue> extends BaseFieldBinding<TValue, "*"> {}

export interface FieldReference<T> {
  readonly key: string & ToSql;
  readonly table: Table;
  readonly schema: zod.ZodType<T>;
}

export interface SingleFieldBinding<
  TValue = any,
  TKey extends StringKeys<TValue> = StringKeys<TValue>,
  TName extends string = string,
> extends BaseFieldBinding<TValue, TKey, TName> {
  schema: zod.ZodType<TValue[TKey]>;
  equals(
    value: TValue[TKey] | FieldReference<TValue[TKey] | null | undefined> | IncomingValue<TValue[TKey]>,
  ): SelectFieldCondition<TValue, TKey>;

  like(value: TValue[TKey]): SelectFieldCondition<TValue, TKey>;

  /** Case-insensitive literal substring match. */
  containsText(text: string): SelectFieldCondition<TValue, TKey>;

  /** Case-insensitively matches a pattern whose only wildcard is `*`; other characters match themselves. */
  matches(pattern: string): SelectFieldCondition<TValue, TKey>;

  /** The opposite of `matches`. */
  notMatches(pattern: string): SelectFieldCondition<TValue, TKey>;

  greaterThan(
    value: TValue[TKey] | FieldReference<TValue[TKey] | null | undefined> | IncomingValue<TValue[TKey]>,
  ): SelectFieldCondition<TValue, TKey>;

  lessThan(
    value: TValue[TKey] | FieldReference<TValue[TKey] | null | undefined> | IncomingValue<TValue[TKey]>,
  ): SelectFieldCondition<TValue, TKey>;

  greaterThanOrEquals(
    value: TValue[TKey] | FieldReference<TValue[TKey] | null | undefined> | IncomingValue<TValue[TKey]>,
  ): SelectFieldCondition<TValue, TKey>;

  lessThanOrEquals(
    value: TValue[TKey] | FieldReference<TValue[TKey] | null | undefined> | IncomingValue<TValue[TKey]>,
  ): SelectFieldCondition<TValue, TKey>;

  notEquals(
    value:
      | TValue[TKey]
      | FieldReference<TValue[TKey] | null | undefined>
      | IncomingValue<TValue[TKey]>
      | undefined
      | null,
  ): SelectFieldCondition<TValue, TKey>;

  in(values: TValue[TKey][] | Statement | Compilable): SelectFieldCondition<TValue, TKey>;

  notIn(values: TValue[TKey][] | Statement | Compilable): SelectFieldCondition<TValue, TKey>;

  contains(value: unknown): SelectFieldCondition<TValue, TKey>;

  /** A JSON array field that doesn't hold `value`; a missing array holds nothing. */
  notContains(value: unknown): SelectFieldCondition<TValue, TKey>;
}

export type FieldBinding<TValue> = SingleFieldBinding<TValue, StringKeys<TValue>> | AllFieldsBinding<TValue>;

export type SelectCondition<TValue = any> =
  | SelectFieldCondition<TValue, StringKeys<TValue>>
  | SelectCompoundCondition<TValue>
  | SelectExistsCondition<TValue>
  | SelectExpressionCondition<TValue>;

export type Falsy = false | null | undefined | "" | 0;

export interface BaseSelectCondition<TValue> {
  and(...condition: Array<SelectCondition | Falsy>): SelectCondition<TValue>;

  or(...condition: Array<SelectCondition | Falsy>): SelectCondition<TValue>;
}

export interface SelectExistsCondition<TValue> extends BaseSelectCondition<TValue> {
  exists: Compilable;
  /** NOT EXISTS: true when the query gives no row (`notExists`). */
  negated?: boolean;
}

/** A boolean SQL expression as a condition, such as `lower(T.$email).equals(email)`. */
export interface SelectExpressionCondition<TValue> extends BaseSelectCondition<TValue> {
  expression: SqlExpression<zod.ZodType<boolean>>;
}

export interface SelectCompoundCondition<TValue> extends BaseSelectCondition<TValue> {
  type: "AND" | "OR";
  conditions: SelectCondition<TValue>[];
}

export type ValueOfTable<TTable extends Table> = TTable extends Table<infer TValue, any, any> ? TValue : never;
export type InputOfTable<TTable extends Table> =
  TTable extends Table<any, any, infer TSchema> ? zod.input<TSchema> : never;

export interface SelectFieldCondition<TValue = any, TKey extends StringKeys<TValue> = StringKeys<TValue>>
  extends BaseSelectCondition<TValue> {
  field: SingleFieldBinding<TValue, TKey>;
  operator: SqlOperator;
  value: TValue[TKey];
}

export const isFieldReference = (value: unknown): value is SingleFieldBinding =>
  typeof value === "object" &&
  value !== null &&
  TO_SQL_SYMBOL in value &&
  "table" in value &&
  "key" in value &&
  "schema" in value;

export const validateSelectCondition = (condition: unknown, context = "select condition"): SelectCondition => {
  if (!condition || typeof condition !== "object") {
    throw new Error(`Invalid ${context}: expected a zodbase condition, got ${String(condition)}`);
  }

  if ("exists" in condition && isCompilable(condition.exists)) return condition as SelectCondition;
  if ("expression" in condition && condition.expression instanceof SqlExpression) return condition as SelectCondition;

  if ("conditions" in condition) {
    const compound = condition as { conditions: unknown; type?: unknown };
    if ((compound.type !== "AND" && compound.type !== "OR") || !Array.isArray(compound.conditions)) {
      throw new Error(`Invalid ${context}: compound conditions must have type AND/OR and a conditions array`);
    }
    compound.conditions.forEach((childCondition, index) => {
      validateSelectCondition(childCondition, `${context}.conditions[${index}]`);
    });
    return condition as SelectCondition;
  }

  if (!("field" in condition) || !("operator" in condition) || !("value" in condition)) {
    throw new Error(`Invalid ${context}: expected a field condition or compound condition`);
  }
  return condition as SelectCondition;
};

export const buildConditionSql = (
  adaptor: DatabaseAdaptor,
  condition: SelectCondition,
  options?: boolean | { doubleQuote?: boolean; includeTable?: boolean },
): Statement => {
  condition = validateSelectCondition(condition);
  const includeTable = typeof options === "boolean" ? true : (options?.includeTable ?? true);
  return buildValidatedConditionSql(adaptor, condition, includeTable);
};

/**
 * Past this many terms, an AND or OR chain is written as a balanced tree of parenthesised halves:
 * SQLite, for one, parses a flat chain as nested pairs and refuses an expression nested more than
 * 1000 deep, so a chain of a thousand ORs fails.
 */
const BALANCED_CHAIN_LENGTH = 32;

/** The terms of an AND or OR, with those of the same operator nested in it (`a.or(b).or(c)`) lifted in. */
const chainedTerms = (condition: SelectCondition & { type: "AND" | "OR"; conditions: SelectCondition[] }) => {
  const terms: SelectCondition[] = [];
  const pending = [...condition.conditions].reverse();
  while (pending.length) {
    const term = pending.pop();
    if (!term) continue;
    if ("conditions" in term && term.type === condition.type) pending.push(...[...term.conditions].reverse());
    else terms.push(term);
  }
  return terms;
};

const balancedChainSql = (terms: Statement[], operator: string): Statement => {
  if (terms.length === 1) return terms[0]!;
  const middle = Math.ceil(terms.length / 2);
  return sql`(${balancedChainSql(terms.slice(0, middle), operator)}${raw(operator)}${balancedChainSql(terms.slice(middle), operator)})`;
};

const buildValidatedConditionSql = (
  adaptor: DatabaseAdaptor,
  condition: SelectCondition,
  includeTable: boolean,
): Statement => {
  if ("conditions" in condition) {
    const terms = chainedTerms(condition);
    if (terms.length > BALANCED_CHAIN_LENGTH) {
      const built = terms.map((term) => buildValidatedConditionSql(adaptor, term, includeTable));
      return balancedChainSql(built, ` ${condition.type} `);
    }
    return sql`(${join(
      condition.conditions.reduce((result, childCondition) => {
        if (childCondition) {
          result.push(buildValidatedConditionSql(adaptor, childCondition, includeTable));
        }
        return result;
      }, [] as Statement[]),
      ` ${condition.type} `,
    )})`;
  }

  if ("exists" in condition)
    return sql`${raw(condition.negated ? "NOT " : "")}EXISTS (${toQueryStatement(condition.exists).compile(adaptor)})`;

  if ("expression" in condition) return sql`${raw(`(${condition.expression.toSql(adaptor)})`)}`;

  const fieldSql = adaptor.columnSql(condition.field, includeTable);

  if (condition.operator === "JSON_CONTAINS") {
    return adaptor.buildJsonArrayContainsSql(fieldSql, condition.value);
  }

  // Containment of a missing array is NULL in some databases and false in others.
  if (condition.operator === "JSON_NOT_CONTAINS") {
    return sql`(${raw(fieldSql)} IS NULL OR NOT (${adaptor.buildJsonArrayContainsSql(fieldSql, condition.value)}))`;
  }

  if (condition.operator === "CONTAINS_TEXT") {
    return adaptor.buildContainsTextSql(fieldSql, String(condition.value));
  }

  if (condition.operator === "MATCHES" || condition.operator === "NOT MATCHES") {
    return adaptor.buildPatternMatchSql(fieldSql, String(condition.value), condition.operator === "NOT MATCHES");
  }

  if (
    (condition.operator === "IN" || condition.operator === "NOT IN") &&
    Array.isArray(condition.value) &&
    condition.value.length === 0
  ) {
    return sql`${raw(condition.operator === "IN" ? "1 = 0" : "1 = 1")}`;
  }

  // A missing value in the list matches a missing one, as `equals(null)` does: `IN (NULL)` never
  // matches, and `NOT IN (NULL, …)` matches no row at all.
  if (
    (condition.operator === "IN" || condition.operator === "NOT IN") &&
    Array.isArray(condition.value) &&
    condition.value.some((value) => value == null)
  ) {
    const present = condition.value.filter((value) => value != null);
    const negated = condition.operator === "NOT IN";
    const missing = sql`${raw(fieldSql)} ${raw(negated ? "IS NOT NULL" : "IS NULL")}`;
    if (!present.length) return missing;
    return sql`(${missing} ${raw(negated ? "AND" : "OR")} ${raw(fieldSql)} ${raw(condition.operator)} ${raw(adaptor.valueToSql(present))})`;
  }

  if ((condition.operator === "IN" || condition.operator === "NOT IN") && isCompilable(condition.value)) {
    return sql`${raw(fieldSql)} ${raw(condition.operator)} (${toQueryStatement(condition.value).compile(adaptor)})`;
  }

  // A backslash escapes `%`, `_` and itself in every database: SQLite has no escape character of
  // its own, and the others refuse a pattern that ends in theirs.
  if (condition.operator === "LIKE" && typeof condition.value === "string") {
    if (/(?:^|[^\\])(?:\\\\)*\\$/.test(condition.value))
      throw new Error("[zodbase] A LIKE pattern can't end with its escape character, a backslash");
    return sql`${raw(fieldSql)} LIKE ${raw(adaptor.valueToSql(condition.value))} ESCAPE ${raw(adaptor.valueToSql("\\"))}`;
  }

  let check = sql`${raw(condition.operator)}
  ${raw(isFieldReference(condition.value) ? `${adaptor.quoteIdentifier(String(condition.value.table.id))}.${adaptor.quoteIdentifier(String(condition.value.key))}` : adaptor.valueToSql(condition.value))}`;

  // `= NULL` never matches, so a missing value (null or undefined) compares with IS [NOT] NULL.
  if (condition.operator === "=" && condition.value == null) {
    check = sql`IS NULL`;
  } else if (condition.operator === "!=" && condition.value == null) {
    check = sql`IS NOT NULL`;
  }

  return sql`${raw(fieldSql)} ${check}`;
};

export interface SelectQuery<TTable extends Table = Table, TLimit extends number = number> {
  table: TTable;
  /** Joined tables: a cross join pairs every row with every row of its table, so it has no `on`. */
  joins?: (
    | { type: "LEFT" | "INNER"; table: Table; on: SelectCondition }
    | { type: "CROSS"; table: Table; on?: undefined }
  )[];
  /** The fields its rows are grouped by, for aggregates such as `sum`. */
  groupBy?: Array<SingleFieldBinding | SqlExpression>;
  projection?: Selection;
  includes?: Record<string, SelectQuery>;
  fields: FieldBinding<ValueOfTable<TTable>>[];
  where: SelectCondition<ValueOfTable<TTable>> | undefined;
  /** Each term: a field, or an expression (which only the relational compiler orders by). */
  orderBy: Array<{
    field: FieldBinding<ValueOfTable<TTable>> | SqlExpression;
    direction: OrderDirection;
  }>;
  limit: TLimit | undefined;
  offset: number | undefined;
  /** One of the table's indexes that databases with index hints read the rows through. */
  index?: string;
  /** The named queries it starts with, from `db.with(…)`. */
  with?: WithClause;
}

export interface Selection {
  [key: string]: Table | SingleFieldBinding | SqlExpression | Selection;
}
type SelectedTables<P> =
  P extends Table<any, infer N>
    ? N
    : P extends SingleFieldBinding<any, any, infer N>
      ? N
      : P extends Selection
        ? { [K in keyof P]: SelectedTables<P[K]> }[keyof P]
        : never;
type NullableSelection<P, N, R> = [SelectedTables<P>] extends [never]
  ? R
  : true extends IsUnion<SelectedTables<P>>
    ? R
    : SelectedTables<P> extends N
      ? R | null
      : R;
export type SelectionValue<P, N = never> =
  P extends SqlExpression<infer S>
    ? zod.infer<S>
    : P extends Table<infer V, infer Name>
      ? Name extends N
        ? V | null
        : V
      : P extends SingleFieldBinding<infer V, infer K, infer Name>
        ? Name extends N
          ? V[K] | null
          : V[K]
        : P extends Selection
          ? NullableSelection<P, N, { [K in keyof P]: SelectionValue<P[K], SelectedTables<P> extends N ? never : N> }>
          : never;
export type IncludeQuery = Promise<SqlResult<any>> & { readonly [SELECT_QUERY]: { query: SelectQuery } };
type JoinSelection<R, P, N> = P extends Selection ? Omit<R, keyof P> & { [K in keyof P]: SelectionValue<P[K], N> } : R;
type IncludedValue<Q> = Q extends Promise<SqlResult<infer V, any>> ? V[] : never;
type IncludeValues<I> = { [K in keyof I]: IncludedValue<I[K]> };
type NonScalarSelection = { readonly nonScalarSelection: unique symbol };
type QueryScalarValue<R, P, I> = keyof I extends never
  ? P extends undefined
    ? ScalarValue<R>
    : P extends Selection
      ? P[keyof P] extends SingleFieldBinding | SqlExpression
        ? ScalarValue<R>
        : ScalarSubquery<NonScalarSelection>
      : ScalarSubquery<NonScalarSelection>
  : ScalarSubquery<NonScalarSelection>;

export const isScalarSelect = (query: SelectQuery): boolean => {
  if (query.includes && Object.keys(query.includes).length) return false;
  if (query.projection) {
    const values = Object.values(query.projection);
    return values.length === 1 && (isFieldReference(values[0]) || values[0] instanceof SqlExpression);
  }
  return query.fields.length === 1 && query.fields[0]?.key !== "*";
};

export type SelectQueryBuilder<
  TTable extends Table,
  TResultValue,
  TResultLimit extends number,
  TNullable extends string = never,
  TProjection extends Selection | undefined = undefined,
  TIncludes extends Record<string, IncludeQuery> = {},
> = Promise<SqlResult<TResultValue, TResultLimit>> &
  QueryScalarValue<TResultValue, TProjection, TIncludes> & {
    table: TTable;
    leftJoin<T extends Table>(
      table: T,
      on: SelectCondition,
    ): SelectQueryBuilder<
      TTable,
      JoinSelection<TResultValue, TProjection, TNullable | (T extends Table<any, infer N> ? N : never)>,
      TResultLimit,
      TNullable | (T extends Table<any, infer N> ? N : never),
      TProjection,
      TIncludes
    >;
    innerJoin<T extends Table>(
      table: T,
      on: SelectCondition,
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    /** Pairs each row with every row of `table`, such as one row of a single-row named query. */
    crossJoin<T extends Table>(
      table: T,
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    /**
     * Groups the rows by `fields`: one row a group, whose projection gives those fields and
     * aggregates (`sum`, …) of the rest.
     */
    groupBy(
      ...fields: Array<SingleFieldBinding | SqlExpression>
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    include<I extends Record<string, IncludeQuery>>(
      includes: I,
    ): SelectQueryBuilder<
      TTable,
      Omit<TResultValue, keyof I> & IncludeValues<I>,
      TResultLimit,
      TNullable,
      TProjection,
      Omit<TIncludes, keyof I> & I
    >;
    clone(): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    where(
      condition: SelectCondition,
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    limit<TLimit extends number>(
      limit: TLimit,
    ): SelectQueryBuilder<TTable, TResultValue, TLimit, TNullable, TProjection, TIncludes>;
    offset(offset: number): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    one(): SelectQueryBuilder<TTable, TResultValue, 1, TNullable, TProjection, TIncludes>;
    /** Orders by a field, or by an expression such as `caseWhen([[T.$pinned.equals(true), 0]], 1)`. */
    orderBy(
      field: SingleFieldBinding | SqlExpression,
      direction: OrderDirection,
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    /**
     * Looks the rows up through `index`, one of the table's own (`addIndex`), and never by scanning a
     * whole index, where the database takes index hints (CockroachDB); elsewhere the planner still
     * chooses. A CockroachDB query the index can't constrain then fails. For lookups the planner
     * misjudges, such as many keys it gives the average share of rows, which add up to the table.
     * Only for a query without joins, includes or a projection.
     */
    forceIndex(
      index: string,
    ): SelectQueryBuilder<TTable, TResultValue, TResultLimit, TNullable, TProjection, TIncludes>;
    /**
     * The number of rows the query matches, ignoring its ordering, limit and offset. With `upTo`, it
     * reads at most that many, so counting a large match stays cheap: a result of `upTo` means "at
     * least `upTo`".
     */
    count(options?: { upTo?: number }): Promise<number>;
  };

/**
 * Limits, offsets and order directions are spliced into SQL text, so a query runs only with
 * non-negative safe integers and ASC/DESC. Checked when the query executes, like the relational
 * compiler does, so an invalid value rejects rather than throwing while the query is being built.
 */
export const assertSelectArguments = (query: SelectQuery) => {
  for (const [name, value] of [
    ["limit", query.limit],
    ["offset", query.offset],
  ] as const) {
    if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) throw new Error(`Invalid ${name}`);
  }
  for (const { direction } of query.orderBy) {
    if (direction !== "ASC" && direction !== "DESC") throw new Error("Invalid order direction");
  }
  // The name is spliced into SQL text, so only the table's declared indexes are accepted.
  if (query.index !== undefined) {
    if (!query.table.indexes.some(({ id }) => id === query.index)) throw new Error("Invalid index");
    if (
      query.joins?.length ||
      query.includes ||
      query.projection ||
      query.table.sourceTable ||
      query.table.rows ||
      query.with ||
      query.groupBy?.length
    )
      throw new Error("An index hint applies to a single-table select");
  }
};

export type SqlOperator =
  | "="
  | "<"
  | ">"
  | "<="
  | ">="
  | "!="
  | "LIKE"
  | "CONTAINS_TEXT"
  | "MATCHES"
  | "NOT MATCHES"
  | "IN"
  | "NOT IN"
  | "JSON_CONTAINS"
  | "JSON_NOT_CONTAINS";
export type StringOrNever<T> = T extends string ? T : never;

export interface SqlResultTimings {
  wallTimeMs: number;
  databaseTimeMs?: number;
}

export interface SqlResult<TValue = any, TLimit extends number = number> {
  results: TLimit extends 0 ? [] : TValue[];
  first: TLimit extends 0 ? void : TValue | undefined;
  limit?: TLimit;
  timings?: SqlResultTimings;
}

export interface SqlDefiniteResult<TValue, TLimit extends number> extends Omit<SqlResult<TValue, TLimit>, "first"> {
  first: TValue;
}

//result.users;
