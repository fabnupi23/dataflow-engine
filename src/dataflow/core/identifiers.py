"""SQL identifier validation for names that come from pipeline files."""

from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def validate_identifier(value: str, what: str = "identifier") -> str:
    """Accept plain SQL identifiers only (letters, digits, underscore; max 63 chars)."""
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"{what} {value!r} is not a valid identifier "
            "(use letters, digits and underscores; must not start with a digit)"
        )
    return value


def quote_identifier(value: str) -> str:
    """Double-quotes an identifier for SQL (PostgreSQL and DuckDB), escaping quotes."""
    return '"' + value.replace('"', '""') + '"'
