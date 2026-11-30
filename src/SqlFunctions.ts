import * as zod from "zod";
import type DatabaseAdaptor from "./DatabaseAdaptor";
import { buildConditionSql, type FieldReference, type SelectCondition, type SingleFieldBinding } from "./QueryBuilder";
import { divideSql, operandSql, SqlExpression } from "./SqlExpression";
import { TO_SQL_SYMBOL, type ToSql } from "./Statement";
import { createTable, type Table } from "./Table";

// SQL functions and expressions every adaptor compiles. An operand is a field, an expression or a
// literal value, and each function's result carries the schema its value decodes with, as a
// field's does.

type Field<T> = FieldReference<T> & ToSql;
/** A value of type `T` that is never NULL, as arithmetic needs. */
type Operand<T> = T | Field<T> | SqlExpression<zod.ZodType<T>>;
/** The type of an operand's value. */
type ValueOf<O> = O extends SqlExpression<zod.ZodType<infer V>> ? V : O extends Field<infer V> ? V : O;
/** A value of type `T` or NULL. */
type NullableOperand<T> = Operand<T> | Field<T | null | undefined> | SqlExpression<zod.ZodType<T | null>>;

const withAdaptor = (adaptor: DatabaseAdaptor | undefined, purpose: string) => {
  if (!adaptor) throw new Error(`[zodbase] ${purpose} compiles only for a database`);
  return adaptor;
};

const literalSchema = (value: unknown): zod.ZodType =>
  typeof value === "number"
    ? zod.number()
    : typeof value === "boolean"
      ? zod.boolean()
      : value === null
        ? zod.null()
        : zod.string();

/** Arithmetic operands, with a number literal checked as it's given: NaN and infinities have no SQL. */
const numbers = (...values: Operand<number>[]) => {
  for (const value of values) if (typeof value === "number") zod.number().parse(value);
};

/** The schema an operand's value decodes with. */
const schemaOf = (value: unknown): zod.ZodType =>
  value instanceof SqlExpression
    ? value.schema
    : typeof value === "object" && value !== null && "schema" in value && "table" in value
      ? (value as Field<unknown>).schema
      : literalSchema(value);

/** A literal value as an expression, such as a constant column in a projection: `literal(1)`. */
export const literal = <T extends string | number | boolean | null>(value: T) =>
  new SqlExpression((adaptor) => operandSql(value, adaptor), literalSchema(value) as zod.ZodType<T>);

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
export const lower = (value: NullableOperand<string>) =>
  new SqlExpression((adaptor) => `LOWER(${operandSql(value, adaptor)})`, zod.string().nullable());

/** The text in upper case. */
export const upper = (value: NullableOperand<string>) =>
  new SqlExpression((adaptor) => `UPPER(${operandSql(value, adaptor)})`, zod.string().nullable());

/** Any value as text, such as an ID or number to search: `castToText(T.$count)`. */
export const castToText = (value: NullableOperand<unknown>) =>
  new SqlExpression(
    (adaptor) => withAdaptor(adaptor, "castToText").castToTextSql(operandSql(value, adaptor)),
    zod.string().nullable(),
  );

/**
 * The first value that isn't NULL: `coalesce(sum(T.$amount), 0)`, `coalesce(T.$name, T.$externalId, "")`.
 * Typed by the first, without its NULL when the last, the fallback, can't be NULL.
 */
export const coalesce = <F extends NullableOperand<unknown>>(
  first: F,
  ...rest: [...NullableOperand<NonNullable<ValueOf<F>>>[], Operand<NonNullable<ValueOf<F>>>]
) => {
  const values = [first, ...rest];
  const fallback = schemaOf(rest[rest.length - 1]);
  return new SqlExpression(
    (adaptor) => `COALESCE(${values.map((value) => operandSql(value, adaptor)).join(", ")})`,
    (fallback instanceof zod.ZodNullable ? fallback.unwrap() : fallback) as zod.ZodType<NonNullable<ValueOf<F>>>,
  );
};

/** The number of rows (`count()`), or of rows whose `value` isn't NULL (`count(value)`). */
export const count = (value?: NullableOperand<unknown>) =>
  new SqlExpression((adaptor) => `COUNT(${value === undefined ? "*" : operandSql(value, adaptor)})`, zod.number());

/** The number of distinct non-NULL values. */
export const countDistinct = (value: NullableOperand<unknown>) =>
  new SqlExpression((adaptor) => `COUNT(DISTINCT ${operandSql(value, adaptor)})`, zod.number());

/** The average of the non-NULL values, NULL when there are none. */
export const avg = (value: NullableOperand<number>) =>
  new SqlExpression((adaptor) => `AVG(${operandSql(value, adaptor)})`, zod.number().nullable());

/** The sum of the non-NULL values, NULL when there are none: `coalesce(sum(T.$amount), 0)`. */
export const sum = (value: NullableOperand<number>) =>
  new SqlExpression((adaptor) => `SUM(${operandSql(value, adaptor)})`, zod.number().nullable());

/** `left + right`, such as a counter's next value: `add(T.$count, 1)`. */
export const add = (left: Operand<number>, right: Operand<number>) => {
  numbers(left, right);
  return new SqlExpression((adaptor) => `(${operandSql(left, adaptor)} + ${operandSql(right, adaptor)})`, zod.number());
};

/** `left - right`. */
export const subtract = (left: Operand<number>, right: Operand<number>) => {
  numbers(left, right);
  return new SqlExpression((adaptor) => {
    const [minuend, subtrahend] = [operandSql(left, adaptor), operandSql(right, adaptor)];
    return adaptor ? adaptor.subtractSql(minuend, subtrahend) : `(${minuend} - ${subtrahend})`;
  }, zod.number());
};

/**
 * `dividend / divisor` with a fractional result, integers included. A zero divisor gives no
 * number.
 */
export const divide = (dividend: Operand<number>, divisor: Operand<number>) => {
  numbers(dividend, divisor);
  return new SqlExpression((adaptor) => {
    const [numerator, denominator] = [operandSql(dividend, adaptor), operandSql(divisor, adaptor)];
    return adaptor ? adaptor.divideSql(numerator, denominator) : divideSql(numerator, denominator);
  }, zod.number());
};

/** The larger of two numbers, such as a total kept from going below zero: `greatest(total, 0)`. */
export const greatest = (left: Operand<number>, right: Operand<number>) => {
  numbers(left, right);
  return new SqlExpression((adaptor) => {
    const [a, b] = [operandSql(left, adaptor), operandSql(right, adaptor)];
    // CASE rather than GREATEST, which SQLite and older SQL Server lack.
    return `(CASE WHEN ${a} < ${b} THEN ${b} ELSE ${a} END)`;
  }, zod.number());
};

/** The remainder of `dividend` divided by `divisor`, such as the time into a day: `modulo(T.$at, DAY_MS)`. */
export const modulo = (dividend: Operand<number>, divisor: Operand<number>) => {
  numbers(dividend, divisor);
  return new SqlExpression(
    (adaptor) => `(${operandSql(dividend, adaptor)} % ${operandSql(divisor, adaptor)})`,
    zod.number(),
  );
};

type CaseBranches<T> = readonly [
  readonly [SelectCondition, NullableOperand<T>],
  ...(readonly [SelectCondition, NoInfer<NullableOperand<T>>])[],
];

/**
 * The value of the first branch whose condition holds, else `otherwise` (NULL without one):
 * `caseWhen([[T.$status.equals("blocked"), 1]], 0)`. Conditions are the ones `where` takes.
 */
export function caseWhen<T>(branches: CaseBranches<T>, otherwise: NoInfer<Operand<T>>): SqlExpression<zod.ZodType<T>>;
export function caseWhen<T>(
  branches: CaseBranches<T>,
  otherwise?: NoInfer<NullableOperand<T>>,
): SqlExpression<zod.ZodType<T | null>>;
export function caseWhen<T>(branches: CaseBranches<T>, fallback?: NullableOperand<T>) {
  return new SqlExpression(
    (adaptor) => {
      const database = withAdaptor(adaptor, "caseWhen");
      const when = branches
        .map(
          ([condition, value]) =>
            `WHEN ${buildConditionSql(database, condition, true)[TO_SQL_SYMBOL]()} THEN ${operandSql(value, database)}`,
        )
        .join(" ");
      return `CASE ${when}${fallback === undefined ? "" : ` ELSE ${operandSql(fallback, database)}`} END`;
    },
    // Without a fallback, or with one that can be NULL, a row can give NULL.
    fallback === undefined ? schemaOf(branches[0][1]).nullable() : schemaOf(branches[0][1]),
  );
}

/** A condition as a boolean value, such as a projection of whether a row matches. */
export const asBoolean = (condition: SelectCondition) =>
  new SqlExpression(
    (adaptor) => `(${buildConditionSql(withAdaptor(adaptor, "asBoolean"), condition, true)[TO_SQL_SYMBOL]()})`,
    zod.boolean(),
  );

/**
 * The statement's current date and time, as the database reports it. A query that reads it is
 * never served from a query cache that keys on the statement text, such as Hyperdrive's.
 */
export const currentTimestamp = () =>
  new SqlExpression((adaptor) => withAdaptor(adaptor, "currentTimestamp").currentTimestampSql(), zod.date());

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
