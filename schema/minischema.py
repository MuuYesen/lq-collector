"""Small JSON Schema (draft-07 subset) evaluator for the Collector, which ships no jsonschema wheel.

Supports exactly the keywords the v2 schemas use; any other keyword raises so a schema change cannot silently
become a no-op. tests/test_market_view_schema.py cross-checks every fixture against the full `jsonschema` package.
"""
import re

SUPPORTED = {"$schema", "$id", "title", "description", "definitions", "$ref", "type", "const", "enum", "pattern",
             "required", "properties", "additionalProperties", "patternProperties", "items", "minItems", "maxItems",
             "uniqueItems", "minLength", "maxLength", "minimum", "maximum", "oneOf", "allOf", "if", "then", "else",
             "not", "propertyNames", "maxProperties"}
TYPES = {"object": dict, "array": list, "string": str, "boolean": bool, "null": type(None)}


class SchemaError(ValueError):
    def __init__(self, path, message):
        super().__init__(f"{'/'.join(map(str, path))}: {message}")


def _type_ok(value, name):
    if name == "boolean":
        return isinstance(value, bool)
    if isinstance(value, bool):
        return False
    if name == "integer":
        return isinstance(value, int)
    if name == "number":
        return isinstance(value, (int, float))
    return isinstance(value, TYPES[name])


class Validator:
    def __init__(self, schema):
        self.root = schema

    def validate(self, value):
        self._check(self.root, value, ())

    def is_valid(self, value):
        try:
            self.validate(value)
        except SchemaError:
            return False
        return True

    def _ref(self, ref):
        if not ref.startswith("#/"):
            raise ValueError("Unsupported $ref")
        node = self.root
        for part in ref[2:].split("/"):
            node = node[part]
        return node

    def _check(self, schema, value, path):
        unknown = set(schema) - SUPPORTED
        if unknown:
            raise ValueError("Unsupported schema keyword: " + ", ".join(sorted(unknown)))
        if "$ref" in schema:
            self._check(self._ref(schema["$ref"]), value, path)
        if "type" in schema:
            names = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
            if not any(_type_ok(value, n) for n in names):
                raise SchemaError(path, f"must be {schema['type']}")
        if "const" in schema and not (value == schema["const"] and type(value) is type(schema["const"])):
            raise SchemaError(path, f"must equal {schema['const']!r}")
        if "enum" in schema and not any(value == e and type(value) is type(e) for e in schema["enum"]):
            raise SchemaError(path, "is not an allowed value")
        if isinstance(value, str):
            if "pattern" in schema and re.search(schema["pattern"], value) is None:
                raise SchemaError(path, "does not match its pattern")
            if len(value) < schema.get("minLength", 0) or len(value) > schema.get("maxLength", 1 << 62):
                raise SchemaError(path, "has an invalid length")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if "minimum" in schema and value < schema["minimum"] or "maximum" in schema and value > schema["maximum"]:
                raise SchemaError(path, "is out of range")
        if isinstance(value, list):
            if len(value) < schema.get("minItems", 0) or len(value) > schema.get("maxItems", 1 << 62):
                raise SchemaError(path, "has an invalid item count")
            if schema.get("uniqueItems") and len({repr(v) for v in value}) != len(value):
                raise SchemaError(path, "has duplicate items")
            if "items" in schema:
                for index, item in enumerate(value):
                    self._check(schema["items"], item, path + (index,))
        if isinstance(value, dict):
            self._object(schema, value, path)
        for sub in schema.get("allOf", ()):
            self._check(sub, value, path)
        if "oneOf" in schema:
            if sum(self._valid(sub, value, path) for sub in schema["oneOf"]) != 1:
                raise SchemaError(path, "must match exactly one alternative")
        if "not" in schema and self._valid(schema["not"], value, path):
            raise SchemaError(path, "matches a forbidden shape")
        if "if" in schema:
            if self._valid(schema["if"], value, path):
                if "then" in schema:
                    self._check(schema["then"], value, path)
            elif "else" in schema:
                self._check(schema["else"], value, path)

    def _valid(self, schema, value, path):
        try:
            self._check(schema, value, path)
        except SchemaError:
            return False
        return True

    def _object(self, schema, value, path):
        if len(value) > schema.get("maxProperties", 1 << 62):
            raise SchemaError(path, "has too many properties")
        for name in schema.get("required", ()):
            if name not in value:
                raise SchemaError(path + (name,), "is required")
        properties, patterns = schema.get("properties", {}), schema.get("patternProperties", {})
        for name, item in value.items():
            if "propertyNames" in schema:
                self._check(schema["propertyNames"], name, path + (name,))
            matched = False
            if name in properties:
                matched = True
                self._check(properties[name], item, path + (name,))
            for pattern, sub in patterns.items():
                if re.search(pattern, name):
                    matched = True
                    self._check(sub, item, path + (name,))
            if not matched:
                extra = schema.get("additionalProperties", True)
                if extra is False:
                    raise SchemaError(path + (name,), "is not allowed")
                if isinstance(extra, dict):
                    self._check(extra, item, path + (name,))
