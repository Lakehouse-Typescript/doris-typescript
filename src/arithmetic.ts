import { DataType as D } from 'datafusion-typescript';
import {
  DFSchema,
  exprs,
  nodes,
  plans,
  type LogicalExpr,
  type LogicalPlan,
} from 'datafusion-typescript/engine';

const integers = [D.Int8, D.Int16, D.Int32, D.Int64] as const;

// Doris promotes the common integer width before the operation. Widening just
// the aggregate would keep an already wrapped product in SUM(a * b).
export function promoteArithmetic(plan: LogicalPlan): LogicalPlan {
  const original = plan.inputs();
  const inputs = original.map(promoteArithmetic);
  let changed = inputs.some((input, i) => input !== original[i]);
  let scope: LogicalPlan | undefined;
  function rewrite(expr: LogicalExpr): LogicalExpr {
    if ('subquery' in expr) {
      const query = expr.subquery.withPlan(promoteArithmetic(expr.subquery.plan));
      return query === expr.subquery ? expr : nodes.withSubquery(expr, query);
    }
    if (expr.kind !== 'binary' || !['+', '-', '*'].includes(expr.op)) {
      return expr;
    }
    scope ??=
      inputs.length === 1
        ? inputs[0]
        : new nodes.EmptyRelation(false, new DFSchema(inputs.flatMap((input) => input.schema.fields)));
    const types = new nodes.Projection([expr.left.as('lhs'), expr.right.as('rhs')], scope).schema;
    const left = integers.findIndex((t) => t.kind === types.field(0).type.kind);
    const right = integers.findIndex((t) => t.kind === types.field(1).type.kind);
    if (left < 0 || right < 0) {
      return expr;
    }
    const type = integers[Math.max(left, right) + 1];
    return type ? new exprs.BinaryExpr(expr.left.cast(type), expr.op, expr.right.cast(type)) : expr;
  }
  const expressions = plan.expressions().map((expr) => {
    const mapped = exprs.mapUp(expr, rewrite);
    changed ||= mapped !== expr;
    return plans.namesOutput(plan) ? plans.keepName(expr, mapped) : mapped;
  });
  return changed ? plan.rebuild(expressions, inputs) : plan;
}
