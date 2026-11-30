"""Declarative schema: field specs, coercion, validation, violations."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional


@dataclass
class FieldSpec:
    type: str = "string"          # string|number|integer|boolean|timestamp|json
    required: bool = False
    default: Any = None
    has_default: bool = False
    min: Optional[float] = None
    max: Optional[float] = None
    pattern: Optional[str] = None
    enum: Optional[list] = None
    coerce: bool = True

    @staticmethod
    def from_dict(d: dict) -> "FieldSpec":
        return FieldSpec(
            type=d.get("type", "string"),
            required=bool(d.get("required", False)),
            default=d.get("default"),
            has_default="default" in d,
            min=d.get("min"), max=d.get("max"),
            pattern=d.get("pattern"), enum=d.get("enum"),
            coerce=bool(d.get("coerce", True)))


@dataclass
class Violation:
    field: str
    message: str

    def as_dict(self) -> dict:
        return {"field": self.field, "message": self.message}


class Schema:
    def __init__(self, fields: dict[str, FieldSpec],
                 extra: str = "allow"):  # allow|drop|forbid
        self.fields = fields
        self.extra = extra

    @staticmethod
    def from_dict(d: dict) -> "Schema":
        fields = {k: FieldSpec.from_dict(v if isinstance(v, dict) else {})
                  for k, v in d.get("fields", {}).items()}
        return Schema(fields, extra=d.get("extra", "allow"))

    # -- coercion ---------------------------------------------------------
    def _coerce(self, name: str, spec: FieldSpec, value: Any) -> Any:
        if value is None:
            return None
        try:
            if spec.type == "string":
                return str(value)
            if spec.type == "number":
                return float(value)
            if spec.type == "integer":
                return int(value)
            if spec.type == "boolean":
                if isinstance(value, str):
                    return value.strip().lower() in ("1", "true", "yes", "y")
                return bool(value)
            if spec.type == "timestamp":
                if isinstance(value, (int, float)):
                    return datetime.utcfromtimestamp(value).isoformat() + "Z"
                datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                return str(value)
            if spec.type == "json":
                import json as _j
                return value if not isinstance(value, str) else _j.loads(value)
        except (ValueError, TypeError) as e:
            raise ValueError(f"cannot coerce to {spec.type}: {e}")
        return value

    def validate(self, record: dict) -> tuple[dict, list[Violation]]:
        """Returns (clean_record, violations). Empty violations = valid."""
        out: dict[str, Any] = {}
        violations: list[Violation] = []

        for name, spec in self.fields.items():
            present = name in record and record[name] is not None
            if not present:
                if spec.required:
                    violations.append(Violation(name, "required field missing"))
                elif spec.has_default:
                    out[name] = spec.default
                continue
            try:
                val = self._coerce(name, spec, record[name]) \
                    if spec.coerce else record[name]
            except ValueError as e:
                violations.append(Violation(name, str(e)))
                continue
            # constraint checks
            if spec.type in ("number", "integer") and isinstance(val, (int, float)):
                if spec.min is not None and val < spec.min:
                    violations.append(Violation(name, f"below min {spec.min}"))
                if spec.max is not None and val > spec.max:
                    violations.append(Violation(name, f"above max {spec.max}"))
            if spec.pattern is not None and isinstance(val, str) \
                    and not re.search(spec.pattern, val):
                violations.append(Violation(name, f"pattern {spec.pattern} failed"))
            if spec.enum is not None and val not in spec.enum:
                violations.append(Violation(name, f"not in enum {spec.enum}"))
            out[name] = val

        # unknown fields
        known = set(self.fields)
        extras = [k for k in record if k not in known]
        if extras:
            if self.extra == "forbid":
                for k in extras:
                    violations.append(Violation(k, "unknown field"))
            elif self.extra == "drop":
                pass
            else:
                for k in extras:
                    out[k] = record[k]
        return out, violations
