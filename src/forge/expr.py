"""Safe expression evaluator for pipeline filter/derive specs.

Whitelist AST subset — no attribute access, no calls, no imports.
Supports: literals, record field names, + - * / // % **, comparisons,
and/or/not, parentheses, subscripts on record fields.
"""
from __future__ import annotations

import ast
import operator
from typing import Any, Callable

_BINOPS = {
    ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
    ast.Div: operator.truediv, ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
}
_CMP = {
    ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt,
    ast.LtE: operator.le, ast.Gt: operator.gt, ast.GtE: operator.ge,
    ast.In: lambda a, b: a in b, ast.NotIn: lambda a, b: a not in b,
    ast.Is: lambda a, b: a is b, ast.IsNot: lambda a, b: a is not b,
}


def _pow(a: float, b: float) -> float:
    if abs(b) > 1024:
        raise ValueError("exponent too large")
    return operator.pow(a, b)


class _Eval(ast.NodeVisitor):
    def __init__(self, record: dict):
        self.record = record

    def visit_Expression(self, node):
        return self.visit(node.body)

    def visit_Constant(self, node):
        if isinstance(node.value, (str, int, float, bool, type(None))):
            return node.value
        raise ValueError(f"disallowed literal {node.value!r}")

    def visit_Name(self, node):
        if node.id in ("True", "False", "None"):
            return {"True": True, "False": False, "None": None}[node.id]
        # missing fields evaluate to None (SQL NULL semantics) so guards
        # like `x if x is not None else d` work on sparse records
        return self.record.get(node.id)

    def visit_BinOp(self, node):
        op = _BINOPS.get(type(node.op))
        if op is None:
            if isinstance(node.op, ast.Pow):
                return _pow(self.visit(node.left), self.visit(node.right))
            raise ValueError(f"disallowed operator {type(node.op).__name__}")
        return op(self.visit(node.left), self.visit(node.right))

    def visit_UnaryOp(self, node):
        v = self.visit(node.operand)
        if isinstance(node.op, ast.USub):
            return -v
        if isinstance(node.op, ast.UAdd):
            return +v
        if isinstance(node.op, ast.Not):
            return not v
        raise ValueError("disallowed unary op")

    def visit_BoolOp(self, node):
        vals = [self.visit(v) for v in node.values]
        if isinstance(node.op, ast.And):
            return all(vals)
        if isinstance(node.op, ast.Or):
            return any(vals)
        raise ValueError("disallowed bool op")

    def visit_Compare(self, node):
        left = self.visit(node.left)
        for op, comp in zip(node.ops, node.comparators):
            f = _CMP.get(type(op))
            if f is None:
                raise ValueError(f"disallowed comparison {type(op).__name__}")
            right = self.visit(comp)
            if not f(left, right):
                return False
            left = right
        return True

    def visit_IfExp(self, node):
        return self.visit(node.body) if self.visit(node.test) \
            else self.visit(node.orelse)

    def visit_Subscript(self, node):
        base = self.visit(node.value)
        idx = self.visit(node.slice)
        if isinstance(base, dict):
            return base.get(idx)
        if isinstance(base, (list, tuple)) and isinstance(idx, int):
            return base[idx]
        raise TypeError("unsupported subscript")

    def generic_visit(self, node):
        raise ValueError(f"disallowed expression element {type(node).__name__}")


def compile_expr(expr: str) -> Callable[[dict], Any]:
    """Parse once, evaluate per record. Raises ValueError on bad syntax."""
    tree = ast.parse(expr, mode="eval")
    # pre-validate the whole tree before returning
    _validate(tree)

    def ev(record: dict) -> Any:
        return _Eval(record).visit(tree)

    return ev


def _validate(tree: ast.AST) -> None:
    allowed = (
        ast.Expression, ast.Constant, ast.Name, ast.BinOp, ast.UnaryOp,
        ast.BoolOp, ast.Compare, ast.Subscript, ast.Load,
        ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod,
        ast.Pow, ast.USub, ast.UAdd, ast.Not, ast.And, ast.Or,
        ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.In,
        ast.NotIn, ast.List, ast.Tuple, ast.IfExp, ast.Index,
        ast.Is, ast.IsNot,
    )
    for node in ast.walk(tree):
        if not isinstance(node, allowed):
            raise ValueError(
                f"disallowed expression element {type(node).__name__}")
        if isinstance(node, ast.Name) and node.id.startswith("__"):
            raise ValueError("dunder names not allowed")
