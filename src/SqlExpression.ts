import * as zod from "zod";
import { createSelectCondition } from "./Bindings";
import type DatabaseAdaptor from "./DatabaseAdaptor";
import { quoteIdentifier } from "./Escaping";
import { sql, valueToSql } from "./index";
import type { FieldReference, SelectCondition } from "./QueryBuilder";
import { type Compilable, isCompilable, toQueryStatement } from "./QueryStatement";
import { type Statement, TO_SQL_SYMBOL, type ToSql } from "./Statement";

export class SqlExpression<T extends zod.ZodType = zod.ZodType> implements ToSql {
  constructor(
    private readonly source: Statement | ((adaptor?: DatabaseAdaptor) => string),
    readonly schema: T,
  ) {}

  get statement(): Statement {
    return typeof this.source === "function" ? this : this.source;
  }

  toSql(adaptor?: DatabaseAdaptor): string {
    return typeof this.source === "function" ? this.source(adaptor) : this.source[TO_SQL_SYMBOL]();
  }

  [TO_SQL_SYMBOL]() {
    return this.toSql();
  }

  /** `expression = value`; a missing value compares with IS NULL, as a field's `equals` does. */
  equals(value: unknown): SelectCondition {
    return compare(this, "=", value);
  }

  /** `expression <> value`; a missing value compares with IS NOT NULL. */
  notEquals(value: unknown): SelectCondition {
    return compare(this, "!=", value);
  }

  lessThan(value: unknown): SelectCondition {
    return compare(this, "<", value);
  }

  lessThanOrEquals(value: unknown): SelectCondition {
    return compare(this, "<=", value);
  }

  greaterThan(value: unknown): SelectCondition {
    return compare(this, ">", value);
  }

  greaterThanOrEquals(value: unknown): SelectCondition {
    return compare(this, ">=", value);
  }

  /** In a list of values (an empty list matches nothing) or the rows of a single-column query. */
  in(values: readonly unknown[] | Compilable): SelectCondition {
    return compare(this, "IN", values);
  }

  /** In neither a list of values (an empty list matches everything) nor a query's rows. */
  notIn(values: readonly unknown[] | Compilable): SelectCondition {
    return compare(this, "NOT IN", values);
  }

  /** `LIKE pattern`, with a backslash escaping `%`, `_` and itself, as a field's `like` does. */
  like(pattern: string): SelectCondition {
    if (/(?:^|[^\\])(?:\\\\)*\\$/.test(pattern))
      throw new Error("[zodbase] A LIKE pattern can't end with its escape character, a backslash");
    return condition(
      (adaptor) => `${this.wrapped(adaptor)} LIKE ${literalSql(pattern, adaptor)} ESCAPE ${literalSql("\\", adaptor)}`,
    );
  }

  /** The expression in parentheses, to stand as one operand of another. */
  wrapped(adaptor?: DatabaseAdaptor): string {
    return `(${this.toSql(adaptor)})`;
  }
}

const literalSql = (value: unknown, adaptor?: DatabaseAdaptor) =>
  adaptor ? adaptor.valueToSql(value) : valueToSql(value);

/** A field, an expression or a literal value as SQL, to use as an operand. */
export const operandSql = (value: unknown, adaptor?: DatabaseAdaptor): string => {
  if (value instanceof SqlExpression) return value.wrapped(adaptor);
  if (isFieldOperand(value)) return qualifiedField(value, adaptor);
  return literalSql(value, adaptor);
};

const isFieldOperand = (value: unknown): value is FieldReference<unknown> =>
  typeof value === "object" &&
  value !== null &&
  TO_SQL_SYMBOL in value &&
  "table" in value &&
  "key" in value &&
  "schema" in value;

const condition = (toSql: (adaptor?: DatabaseAdaptor) => string): SelectCondition =>
  createSelectCondition({ expression: new SqlExpression(toSql, zod.boolean()) } as never);

const compare = (
  expression: SqlExpression,
  operator: "=" | "!=" | "<" | "<=" | ">" | ">=" | "IN" | "NOT IN",
  value: unknown,
): SelectCondition =>
  condition((adaptor) => {
    const left = expression.wrapped(adaptor);
    if (operator === "IN" || operator === "NOT IN") {
      if (isCompilable(value)) {
        if (!adaptor) throw new Error("[zodbase] A subquery compiles only for a database");
        return `${left} ${operator} (${toQueryStatement(value).compile(adaptor)[TO_SQL_SYMBOL]()})`;
      }
      const values = value as readonly unknown[];
      if (!values.length) return operator === "IN" ? "1 = 0" : "1 = 1";
      return `${left} ${operator} (${values.map((item) => operandSql(item, adaptor)).join(", ")})`;
    }
    if (value == null && (operator === "=" || operator === "!=")) {
      return `${left} ${operator === "=" ? "IS NULL" : "IS NOT NULL"}`;
    }
    return `${left} ${operator === "!=" ? "<>" : operator} ${operandSql(value, adaptor)}`;
  });

/**
 * The value the row being written brings for `field`: in the `.where(…)` of an update of rows
 * (`update(table, rows).by(key)`), to compare a stored value with
 * (`.where(T.$at.lessThan(incoming(T.$at)))`), and in an upsert's `doUpdate(values)`, to combine
 * with the existing row's (`{ count: add(T.$count, incoming(T.$count)) }`). Anywhere else it has no
 * value, and building it throws.
 */
export class IncomingValue<T = unknown> extends SqlExpression<zod.ZodType<T>> {
  constructor(readonly field: FieldReference<T>) {
    super((adaptor) => {
      if (adaptor?.incomingSql) return adaptor.incomingSql(String(field.key));
      throw new Error(
        `[zodbase] incoming(${String(field.key)}) has a value only in an update of rows' .where(…) or an upsert's doUpdate(…)`,
      );
    }, field.schema);
  }
}

/** A field's value in the row an update of rows is updating (`IncomingValue`). */
export const incoming = <T>(field: FieldReference<T> & ToSql) => new IncomingValue<T>(field);

/** Trusted SQL projection with a schema for driver-value decoding. */
export const expression = <T extends zod.ZodType>(statement: Statement, schema: T) =>
  new SqlExpression(statement, schema);

const qualifiedField = (field: FieldReference<unknown>, adaptor?: DatabaseAdaptor) => {
  if (adaptor) return adaptor.columnSql(field as never);
  const quote = (name: string) => quoteIdentifier(name);
  return `${quote(String(field.table.id))}.${quote(String(field.key))}`;
};

/** The larger of two numbers, such as a total kept from going below zero: `greatest(total, 0)`. */
export const greatest = (left: NumericOperand, right: NumericOperand) => {
  const first = numericOperand(left);
  const second = numericOperand(right);
  return new SqlExpression((adaptor) => {
    const [a, b] = [first(adaptor), second(adaptor)];
    // CASE rather than GREATEST, which SQLite and older SQL Server lack.
    return `(CASE WHEN ${a} < ${b} THEN ${b} ELSE ${a} END)`;
  }, zod.number());
};

/** Sum a numeric column. SQL returns NULL when there are no non-null inputs. */
export const sum = (
  value: (FieldReference<number | null | undefined> & ToSql) | SqlExpression<zod.ZodType<number | null>>,
) => new SqlExpression((adaptor) => `SUM(${operandSql(value, adaptor)})`, zod.number().nullable());

/** Use a typed literal when the SQL expression yields NULL. */
export const coalesce = <T extends zod.ZodType>(
  value: SqlExpression<zod.ZodNullable<T>>,
  fallback: zod.input<NoInfer<T>>,
) => {
  const schema = value.schema.unwrap();
  const literal = schema.parse(fallback);
  return new SqlExpression((adaptor) => {
    const fallbackSql = adaptor ? adaptor.valueToSql(literal) : valueToSql(literal);
    return `COALESCE(${value.toSql(adaptor)}, ${fallbackSql})`;
  }, schema);
};

/** Embed a single-column SELECT (a builder, or compiled SQL) as a scalar value. */
export const scalar = <T extends zod.ZodType>(query: Compilable | Statement, schema: T) => {
  if (!isCompilable(query)) return expression(sql`(${query})`, schema);
  const statement = toQueryStatement(query);
  return new SqlExpression((adaptor) => {
    if (!adaptor) throw new Error("[zodbase] A scalar subquery compiles only for a database");
    return `(${statement.compile(adaptor)[TO_SQL_SYMBOL]()})`;
  }, schema);
};

type NumericOperand = number | SqlExpression<zod.ZodType<number>> | (FieldReference<number> & ToSql);

const numericOperand = (value: NumericOperand): ((adaptor?: DatabaseAdaptor) => string) => {
  if (typeof value === "number") {
    const literal = zod.number().parse(value).toString();
    return () => literal;
  }
  if (value instanceof SqlExpression) return (adaptor) => `(${value.toSql(adaptor)})`;
  return (adaptor) => qualifiedField(value, adaptor);
};

// An exponent literal avoids integer division and fixed-scale rounding on MySQL and MariaDB.
export const divideSql = (dividend: string, divisor: string): string => `(${dividend} / (1.0e0 * ${divisor}))`;

/**
 * Divide with fractional results, including when both operands are integers.
 * Callers must supply a nonzero divisor for a numeric result.
 */
export const divide = (dividend: NumericOperand, divisor: NumericOperand) => {
  const left = numericOperand(dividend);
  const right = numericOperand(divisor);
  return new SqlExpression((adaptor) => {
    const numerator = left(adaptor);
    const denominator = right(adaptor);
    return adaptor ? adaptor.divideSql(numerator, denominator) : divideSql(numerator, denominator);
  }, zod.number());
};

/** `left + right`, such as a counter's next value: `add(Table.$count, 1)`. */
export const add = (left: NumericOperand, right: NumericOperand) => {
  const augend = numericOperand(left);
  const addend = numericOperand(right);
  return new SqlExpression((adaptor) => `(${augend(adaptor)} + ${addend(adaptor)})`, zod.number());
};

export const subtract = (left: NumericOperand, right: NumericOperand) => {
  const minuend = numericOperand(left);
  const subtrahend = numericOperand(right);
  return new SqlExpression((adaptor) => {
    const leftSql = minuend(adaptor);
    const rightSql = subtrahend(adaptor);
    return adaptor ? adaptor.subtractSql(leftSql, rightSql) : `(${leftSql} - ${rightSql})`;
  }, zod.number());
};
