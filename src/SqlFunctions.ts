import * as zod from "zod";
import type DatabaseAdaptor from "./DatabaseAdaptor";
import { buildConditionSql, type FieldReference, type SelectCondition, type SingleFieldBinding } from "./QueryBuilder";
import { operandSql, SqlExpression } from "./SqlExpression";
import { TO_SQL_SYMBOL, type ToSql } from "./Statement";
import { createTable, type Table } from "./Table";

// SQL functions and expressions every adaptor compiles, each typed by the value it gives. An
// operand is a field, an expression or a literal value.

type Field<T> = FieldReference<T> & ToSql;
type Operand<T> = T | Field<T | null | undefined> | SqlExpression<zod.ZodType<T>>;
type TextOperand = Operand<string> | SqlExpression<zod.ZodType<string | null>>;

const withAdaptor = (adaptor: DatabaseAdaptor | undefined, purpose: string) => {
  if (!adaptor) throw new Error(`[zodbase] ${purpose} compiles only for a database`);
  return adaptor;
};

/** A literal value as an expression, such as a constant column in a projection: `literal(1)`. */
export const literal = <T extends string | number | boolean | null>(value: T) =>
  new SqlExpression(
    (adaptor) => operandSql(value, adaptor),
    (typeof value === "number"
      ? zod.number()
      : typeof value === "boolean"
        ? zod.boolean()
        : value === null
          ? zod.null()
          : zod.string()) as unknown as zod.ZodType<T>,
  );

/**
 * A JSON document as a value: compare a JSON column with it as a document,
 * `jsonValue(holds).equals(T.$holds)`, which a field's `equals` can't (an array there is a list
 * of values). Each database compares it as it stores JSON.
 */
export const jsonValue = (value: unknown) =>
  new SqlExpression(
    (adaptor) =>
      withAdaptor(adaptor, "jsonValue").jsonLiteralSql(
        withAdaptor(adaptor, "jsonValue").valueToSql(JSON.stringify(value)),
      ),
    zod.unknown(),
  );

/** The text in lower case: compare case-insensitively with `lower(T.$email).equals(email)`. */
export const lower = (value: TextOperand) =>
  new SqlExpression((adaptor) => `LOWER(${operandSql(value, adaptor)})`, zod.string());

/** The text in upper case. */
export const upper = (value: TextOperand) =>
  new SqlExpression((adaptor) => `UPPER(${operandSql(value, adaptor)})`, zod.string());

/** Any value as text, such as an ID or number to search: `castToText(T.$count)`. */
export const castToText = (value: Operand<unknown>) =>
  new SqlExpression(
    (adaptor) => withAdaptor(adaptor, "castToText").castToTextSql(operandSql(value, adaptor)),
    zod.string().nullable(),
  );

/**
 * The first value that isn't NULL: `coalesceOf(T.$name, T.$externalId, "")`. Typed by the last, the
 * fallback, which a NULL can't pass.
 */
export const coalesceOf = <T>(...values: [...Operand<unknown>[], Operand<T>]) =>
  new SqlExpression(
    (adaptor) => `COALESCE(${values.map((value) => operandSql(value, adaptor)).join(", ")})`,
    zod.custom<T>(() => true),
  );

/** The number of rows (`count()`), or of rows whose `value` isn't NULL (`count(value)`). */
export const count = (value?: Operand<unknown>) =>
  new SqlExpression(
    (adaptor) => `COUNT(${value === undefined ? "*" : operandSql(value, adaptor)})`,
    zod.coerce.number(),
  );

/** The number of distinct non-NULL values. */
export const countDistinct = (value: Operand<unknown>) =>
  new SqlExpression((adaptor) => `COUNT(DISTINCT ${operandSql(value, adaptor)})`, zod.coerce.number());

/** The average of the non-NULL values, NULL when there are none. */
export const avg = (value: Operand<number>) =>
  new SqlExpression((adaptor) => `AVG(${operandSql(value, adaptor)})`, zod.coerce.number().nullable());

/** The remainder of `dividend` divided by `divisor`, such as the time into a day: `modulo(T.$at, DAY_MS)`. */
export const modulo = (dividend: Operand<number>, divisor: Operand<number>) =>
  new SqlExpression((adaptor) => `(${operandSql(dividend, adaptor)} % ${operandSql(divisor, adaptor)})`, zod.number());

/**
 * The value of the first branch whose condition holds, else `otherwise` (NULL without one):
 * `caseWhen([[T.$status.equals("blocked"), 1]], 0)`. Conditions are the ones `where` takes.
 */
export const caseWhen = <T>(
  branches: readonly (readonly [SelectCondition, Operand<T>])[],
  ...otherwise: [] | [Operand<T>]
) => {
  if (!branches.length) throw new Error("[zodbase] caseWhen needs at least one branch");
  return new SqlExpression(
    (adaptor) => {
      const database = withAdaptor(adaptor, "caseWhen");
      const when = branches
        .map(
          ([condition, value]) =>
            `WHEN ${buildConditionSql(database, condition, true)[TO_SQL_SYMBOL]()} THEN ${operandSql(value, database)}`,
        )
        .join(" ");
      const fallback = otherwise.length ? ` ELSE ${operandSql(otherwise[0], database)}` : "";
      return `CASE ${when}${fallback} END`;
    },
    zod.custom<T>(() => true),
  );
};

/** A condition as a boolean value, such as a projection of whether a row matches. */
export const holds = (condition: SelectCondition) =>
  new SqlExpression(
    (adaptor) => `(${buildConditionSql(withAdaptor(adaptor, "holds"), condition, true)[TO_SQL_SYMBOL]()})`,
    zod.boolean(),
  );

/**
 * The statement's current date and time, as the database reports it. A query that reads it is
 * never served from a query cache that keys on the statement text, such as Hyperdrive's.
 */
export const currentTimestamp = () =>
  new SqlExpression((adaptor) => withAdaptor(adaptor, "currentTimestamp").currentTimestampSql(), zod.unknown());

/** A new random UUID as text, made by the database. */
export const randomUuid = () =>
  new SqlExpression((adaptor) => withAdaptor(adaptor, "randomUuid").randomUuidSql(), zod.string());

/**
 * The elements of `field`, a JSON array of objects, as a table named `name` with a row per element:
 * each of `schema`'s keys reads that property of the element, as text (NULL where it's missing). A
 * missing array has no elements. Join it to the field's table to expand each row's array
 * (`crossJoin`), or select from it inside a subquery of that table, such as
 * `exists(db.select(Items, { id: Items.$id }).where(Items.$id.equals(fieldId)))`.
 */
export const jsonElements = <TShape extends Record<string, zod.ZodType<string | null>>, N extends string>(
  field: SingleFieldBinding,
  name: N,
  shape: TShape,
): Table<zod.infer<zod.ZodObject<TShape>>, N, zod.ZodObject<TShape>> => {
  const source = createTable({ id: name, schema: zod.object(shape) });
  source.jsonElements = field;
  return source as unknown as Table<zod.infer<zod.ZodObject<TShape>>, N, zod.ZodObject<TShape>>;
};
