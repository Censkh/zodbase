import { getZodTypeFields } from "zod-meta";
import { quoteIdentifier } from "./Escaping";
import type { Falsy, SelectCondition, SingleFieldBinding, ValueOfTable } from "./QueryBuilder";
// Type-only: the browser entry loads tables and bindings without the SQL compiler.
import type { Compilable } from "./QueryStatement";
import { TO_SQL_SYMBOL } from "./Statement";
import type { Bindings, Table } from "./Table";

export const createTableBinding = <TTable extends Table>(table: TTable): Bindings<ValueOfTable<TTable>> => {
  const binding: Bindings<ValueOfTable<TTable>> = {} as any;

  const fields = getZodTypeFields(table.schema);

  for (const field of fields) {
    const fieldBinding: SingleFieldBinding<any, any> = {
      key: Object.assign(field.key, {
        [TO_SQL_SYMBOL]: () => quoteIdentifier(field.key),
      }),
      [TO_SQL_SYMBOL]: () => quoteIdentifier(field.key),
      table: table as any,
      schema: field.schema,

      equals(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "=",
          value,
        }) as any;
      },

      like(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "LIKE",
          value,
        }) as any;
      },

      containsText(text) {
        return createSelectCondition({ field: fieldBinding, operator: "CONTAINS_TEXT", value: text }) as any;
      },

      matches(pattern) {
        return createSelectCondition({ field: fieldBinding, operator: "MATCHES", value: pattern }) as any;
      },

      notMatches(pattern) {
        return createSelectCondition({ field: fieldBinding, operator: "NOT MATCHES", value: pattern }) as any;
      },

      greaterThan(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: ">",
          value,
        }) as any;
      },

      lessThan(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "<",
          value,
        }) as any;
      },

      greaterThanOrEquals(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: ">=",
          value,
        }) as any;
      },

      lessThanOrEquals(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "<=",
          value,
        }) as any;
      },

      notEquals(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "!=",
          value,
        }) as any;
      },

      in(values) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "IN",
          value: values,
        }) as any;
      },

      notIn(values) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "NOT IN",
          value: values,
        }) as any;
      },

      contains(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "JSON_CONTAINS",
          value,
        }) as any;
      },

      notContains(value) {
        return createSelectCondition({
          field: fieldBinding,
          operator: "JSON_NOT_CONTAINS",
          value,
        }) as any;
      },
    };
    // @ts-expect-error
    binding[field.key] = fieldBinding;
  }

  return binding as Bindings<ValueOfTable<TTable>>;
};

/** True when the query gives any row; compiled with the condition. */
export const exists = (query: Compilable): SelectCondition => createSelectCondition({ exists: query });

/** True when the query gives no row; compiled with the condition. */
export const notExists = (query: Compilable): SelectCondition =>
  createSelectCondition({ exists: query, negated: true });

export const createSelectCondition = (options: Omit<SelectCondition, "and" | "or">): SelectCondition => {
  return {
    ...options,

    and(...condition: Array<SelectCondition | Falsy>): SelectCondition {
      return createSelectCondition({
        type: "AND",
        conditions: [this, ...condition.filter((item): item is SelectCondition => Boolean(item))],
      });
    },

    or(...condition: Array<SelectCondition | Falsy>): SelectCondition {
      return createSelectCondition({
        type: "OR",
        conditions: [this, ...condition.filter((item): item is SelectCondition => Boolean(item))],
      });
    },
  } as SelectCondition;
};
