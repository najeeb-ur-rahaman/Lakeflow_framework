import re
from datetime import date

import yaml

SETTINGS = {'type', 'url', 'name', 'path', 'enabled', 'auth', 'records_at', 'for_each',
            'allow_empty', 'load_by', 'start_date', 'query', 'max_concurrent'}
REQUIRED = {"api": ["url"], "sql": ["query"]}
AUTH_TYPES = {"none", "oauth"}


def load_sources(file_path):
    with open(file_path) as f:
        config = yaml.safe_load(f)
    defaults = config.get("defaults", {})
    return [{**defaults, **source} for source in config["sources"]]


def load_tables(file_path):
    with open(file_path) as f:
        return yaml.safe_load(f)["tables"]


def validate(sources):
    errors = []
    names = []
    for number, source in enumerate(sources, start=1):
        label = source.get("name", f"source number {number}")

        if "name" not in source:
            errors.append(f"{label}: 'name' is missing")
        else:
            if source["name"] in names:
                errors.append(f"{label}: 'name' is not unique")
            if not re.fullmatch(r"[a-z][a-z0-9_]*", source["name"]):
                errors.append(f"{label}: name is not a valid format")

        for item in source:
            if item not in SETTINGS:
                errors.append(f"{label}: unknown setting '{item}'")

        if source.get("type") not in REQUIRED:
            errors.append(f"{label}: unknown type '{source.get('type')}'")
        for setting in REQUIRED.get(source.get("type"), []):
            if setting not in source:
                errors.append(f"{label}: '{setting}' is missing")

        auth_type = source.get("auth", {"type": "none"}).get("type")
        if auth_type not in AUTH_TYPES:
            errors.append(f"{label}: unknown auth type '{auth_type}'")

        if "for_each" in source and source["for_each"].get("source") not in names:
            errors.append(f"{label}: parent '{source['for_each'].get('source')}' must be listed above it")

        if source.get("load_by") == "date":
            if not isinstance(source.get("start_date"), date):
                errors.append(f"{label}: 'start_date' must be a date like 2026-12-21")
            if "{date}" not in source.get("url", ""):
                errors.append(f"{label}: 'url' must contain {{date}}")

        names.append(source.get("name"))
    return errors


def validate_tables(tables):
    errors = []
    for table in tables:
        name = table.get("name", "?")
        for setting in ("name", "source", "columns", "keys"):
            if setting not in table:
                errors.append(f"{name}: '{setting}' is missing")
        if table.get("load", "latest") not in {"latest", "history"}:
            errors.append(f"{name}: unknown load '{table['load']}'")
        for key in table.get("keys", []):
            if key not in table.get("columns", {}):
                errors.append(f"{name}: key '{key}' is not one of its columns")
        for column, details in table.get("columns", {}).items():
            if set(details) != {"from", "type"}:
                errors.append(f"{name}: column '{column}' needs exactly 'from' and 'type'")
    return errors