import ast
import operator
from typing import Any, Dict

#class ad engine for evaluating expressions in a sandboxed environment with three-valued Kleene logic.

class _UndefinedType:
    """Singleton representing HTCondor's ClassAd UNDEFINED value."""
    def __repr__(self) -> str:
        return "UNDEFINED"

    def __bool__(self) -> bool:
        return False


UNDEFINED = _UndefinedType()

_BIN_OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
}

_CMP_OPS = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
    ast.In: lambda a, b: a in b,
    ast.NotIn: lambda a, b: a not in b,
}


class ClassAdASTEvaluator(ast.NodeVisitor):
    """Sandboxed ClassAd expression evaluator with three-valued Kleene logic."""

    def __init__(self, context: Dict[str, Any]):
        self.context = context

    def visit_Expression(self, node: ast.Expression) -> Any:
        return self.visit(node.body)

    def visit_Constant(self, node: ast.Constant) -> Any:
        return node.value

    def visit_Name(self, node: ast.Name) -> Any:
        if node.id == "UNDEFINED":
            return UNDEFINED
        return self.context.get(node.id, UNDEFINED)

    def visit_Attribute(self, node: ast.Attribute) -> Any:
        if node.attr.startswith("_"):
            raise ValueError(f"Private attribute access '{node.attr}' is disallowed")
        base = self.visit(node.value)
        if base is UNDEFINED or not isinstance(base, dict):
            return UNDEFINED
        return base.get(node.attr, UNDEFINED)

    def visit_Subscript(self, node: ast.Subscript) -> Any:
        base = self.visit(node.value)
        idx = self.visit(node.slice)
        if base is UNDEFINED or idx is UNDEFINED:
            return UNDEFINED
        try:
            return base[idx]
        except (KeyError, IndexError, TypeError):
            return UNDEFINED

    def visit_List(self, node: ast.List) -> list:
        return [self.visit(el) for el in node.elts]

    def visit_Tuple(self, node: ast.Tuple) -> tuple:
        return tuple(self.visit(el) for el in node.elts)

    def visit_UnaryOp(self, node: ast.UnaryOp) -> Any:
        operand = self.visit(node.operand)
        if operand is UNDEFINED:
            return UNDEFINED
        if isinstance(node.op, ast.Not):
            return not bool(operand)
        try:
            if isinstance(node.op, ast.USub):
                return -operand
            if isinstance(node.op, ast.UAdd):
                return +operand
        except TypeError:
            return UNDEFINED
        raise ValueError(f"Unsupported unary operator: {type(node.op).__name__}")

    def visit_BinOp(self, node: ast.BinOp) -> Any:
        left = self.visit(node.left)
        right = self.visit(node.right)
        if left is UNDEFINED or right is UNDEFINED:
            return UNDEFINED
        op_fn = _BIN_OPS.get(type(node.op))
        if not op_fn:
            raise ValueError(f"Unsupported binary operator: {type(node.op).__name__}")
        try:
            return op_fn(left, right)
        except (TypeError, ZeroDivisionError):
            # Mirrors HTCondor's ERROR value collapsing to UNDEFINED
            return UNDEFINED

    def visit_BoolOp(self, node: ast.BoolOp) -> Any:
        if isinstance(node.op, ast.And):
            saw_undefined = False
            for value in node.values:
                res = self.visit(value)
                if res is UNDEFINED:
                    saw_undefined = True
                elif not res:
                    return False
            return UNDEFINED if saw_undefined else True

        if isinstance(node.op, ast.Or):
            saw_undefined = False
            for value in node.values:
                res = self.visit(value)
                if res is UNDEFINED:
                    saw_undefined = True
                elif res:
                    return True
            return UNDEFINED if saw_undefined else False

        raise ValueError(f"Unsupported boolean operator: {type(node.op).__name__}")

    def visit_Compare(self, node: ast.Compare) -> Any:
        left = self.visit(node.left)
        for op, comparator in zip(node.ops, node.comparators):
            right = self.visit(comparator)

            # Meta-operators (`is` / `is not`) like HTCondor =?= and =!=:
            # UNDEFINED only equals UNDEFINED; defined values match by strict type and value.
            if isinstance(op, (ast.Is, ast.IsNot)):
                if left is UNDEFINED or right is UNDEFINED:
                    meta_equal = (left is right)
                else:
                    meta_equal = (type(left) is type(right) and left == right)
                matched = meta_equal if isinstance(op, ast.Is) else (not meta_equal)
                if not matched:
                    return False
                left = right
                continue

            if left is UNDEFINED or right is UNDEFINED:
                return UNDEFINED

            op_fn = _CMP_OPS.get(type(op))
            if not op_fn:
                raise ValueError(f"Unsupported comparison operator: {type(op).__name__}")
            try:
                if not op_fn(left, right):
                    return False
            except TypeError:
                return UNDEFINED
            left = right
        return True

    def visit_IfExp(self, node: ast.IfExp) -> Any:
        """Supports ternary RANK expressions like: 10.0 if job.submitter_id == 'cms' else 1.0"""
        cond = self.visit(node.test)
        if cond is UNDEFINED:
            return UNDEFINED
        return self.visit(node.body) if cond else self.visit(node.orelse)

    def generic_visit(self, node: ast.AST) -> Any:
        raise ValueError(f"Disallowed syntax in ClassAd expression: {type(node).__name__}")

    def visit_Call(self, node: ast.Call) -> Any:
        # Allow safe dict.get(key[, default]) for backwards compatibility with existing .sub files
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
            and not node.keywords
            and 1 <= len(node.args) <= 2
        ):
            target = self.visit(node.func.value)
            if target is UNDEFINED:
                return self.visit(node.args[1]) if len(node.args) == 2 else UNDEFINED
            if isinstance(target, dict):
                key = self.visit(node.args[0])
                default = self.visit(node.args[1]) if len(node.args) == 2 else UNDEFINED
                if key is UNDEFINED:
                    return default
                try:
                    return target.get(key, default)
                except TypeError:
                    return UNDEFINED
        raise ValueError("Function/method calls are disallowed in ClassAd expressions")

def build_classad_context(job: Any, worker: Any) -> Dict[str, Any]:
    """Merges custom_attributes with core fields (core fields take precedence so they cannot be spoofed)."""
    w_dump = worker.model_dump()
    j_dump = job.model_dump()
    return {
        "worker": {**(w_dump.get("custom_attributes") or {}), **w_dump},
        "job": {**(j_dump.get("custom_attributes") or {}), **j_dump},
    }


def evaluate_classad_bool(expr: str, job: Any, worker: Any) -> bool:
    if not expr or not expr.strip():
        return True
    try:
        tree = ast.parse(expr, mode="eval")
        result = ClassAdASTEvaluator(build_classad_context(job, worker)).visit(tree)
        return False if result is UNDEFINED else bool(result)
    except Exception as e:
        print(f"[MASTER] Invalid ClassAd boolean expression '{expr}': {e}")
        return False


def evaluate_classad_float(expr: str, job: Any, worker: Any) -> float:
    if not expr or not expr.strip():
        return 0.0
    try:
        tree = ast.parse(expr, mode="eval")
        result = ClassAdASTEvaluator(build_classad_context(job, worker)).visit(tree)
        return 0.0 if result is UNDEFINED else float(result)
    except Exception as e:
        print(f"[MASTER] Invalid ClassAd rank expression '{expr}': {e}")
        return 0.0