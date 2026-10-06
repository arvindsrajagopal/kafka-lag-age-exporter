"""Source and repository invariants: the exporter stays read-only, keeps TLS verification on,
nothing key-like or ignorable is committed, and text never cites section numbers."""

from __future__ import annotations

import fnmatch
import re
import subprocess
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_SRC = _ROOT / "src" / "kafka_lag_age_exporter"

_FORBIDDEN_ADMIN_METHODS = (
    "list_consumer_groups", "describe_consumer_groups", "list_consumer_group_offsets",
    "alter_consumer_group_offsets", "delete_consumer_groups", "create_topics", "delete_topics",
    "create_partitions", "create_acls", "delete_acls", "describe_acls", "alter_configs",
    "incremental_alter_configs", "describe_configs", "delete_records", "describe_cluster",
    "describe_topics",
)  # fmt: skip
_SOURCE_RULES = (
    (r"\.subscribe\(", "never subscribe: partitions are assigned"),
    (r"\.commit\(|\bstore_offsets\(", "never commit offsets"),
    (r"\b(" + "|".join(_FORBIDDEN_ADMIN_METHODS) + r")\b", "AdminClient: list_offsets() only"),
    (r"\badmin\w*\.(?!list_offsets\b)\w+\(", "AdminClient: list_offsets() only"),
    (r"cached\s*=\s*True", "never use cached watermarks"),
    (r"CERT_NONE|check_hostname\s*=\s*False|_create_unverified_context", "TLS verification on"),
    (r"0\.0\.0\.0", "no wildcard bind defaults"),
    (r"\b(eval|exec)\(|\bpickle\b|\bshelve\b|\bsubprocess\b|os\.system", "no dynamic code"),
    (r"\brequests\b|urllib\.request|http\.client|opentelemetry|sqlite3", "no extra clients"),
)
_KEY_MATERIAL = (
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    r"\bAKIA[0-9A-Z]{16}\b",
    r"\bgh[pousr]_[A-Za-z0-9]{36,}\b",
    r"\bxox[abprs]-[A-Za-z0-9-]{10,}",
)
# Sample paths that .gitignore must keep ignoring, and names no committed file may have.
_MUST_IGNORE = (
    ".venv/x", "pkg/__pycache__/m.pyc", ".pytest_cache/x", ".mypy_cache/x", ".ruff_cache/x",
    ".hypothesis/x", ".coverage", ".env", ".env.local", "tls/server.pem", "tls/server.key",
    "a.p12", "a.pfx", "a.jks", "a.keystore", "client.properties", "secrets/x", "x.log",
    ".bench/run.json", ".scratch/x", ".DS_Store",
)  # fmt: skip
_NEVER_COMMIT = (
    "*.pyc", "*.pem", "*.key", "*.p12", "*.pfx", "*.jks", "*.keystore", "*.truststore",
    "*.properties", ".env", ".env.*", "*.log", "*.tmp", "*.bak", "*.orig", "*.rej", ".DS_Store",
)  # fmt: skip


def _git(*args: str, stdin: str | None = None) -> str:
    result = subprocess.run(  # noqa: S603 - fixed read-only git queries
        ["git", *args],  # noqa: S607
        cwd=_ROOT,
        input=stdin,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode in (0, 1), f"git {args[0]} failed: {result.stderr}"
    return result.stdout


def _repo_files() -> list[Path]:
    """Committed files plus untracked ones not ignored: everything a commit could add."""
    names = _git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split("\0")
    files = [_ROOT / name for name in names if name and (_ROOT / name).is_file()]
    assert files, "no repository files found"
    return files


def _violations(paths: list[Path], patterns: tuple[str, ...]) -> list[str]:
    found = []
    for path in paths:
        text = path.read_bytes().decode("utf-8", errors="replace")
        for number, line in enumerate(text.splitlines(), 1):
            where = f"{path.relative_to(_ROOT)}:{number}"
            found += [where for pattern in patterns if re.search(pattern, line)]
    return found


@pytest.mark.parametrize(("pattern", "rule"), _SOURCE_RULES, ids=[r for _, r in _SOURCE_RULES])
def test_source_never_uses_a_forbidden_call(pattern: str, rule: str) -> None:
    sources = sorted(_SRC.rglob("*.py"))
    assert sources
    assert not _violations(sources, (pattern,)), rule


def test_no_repository_file_holds_key_material() -> None:
    assert not _violations(_repo_files(), _KEY_MATERIAL)


def test_gitignore_covers_key_and_local_files() -> None:
    answers = _git(
        "check-ignore", "--no-index", "--stdin", "-n", "-v", stdin="\n".join(_MUST_IGNORE)
    )
    assert not [line for line in answers.splitlines() if line.startswith("::")]


def test_no_repository_file_cites_section_numbers() -> None:
    """Docs and comments describe behaviour in words; a section sign means nothing to a reader."""
    assert not _violations(_repo_files(), ("\u00a7",))  # escaped so this file never matches


def test_no_repository_file_has_an_ignorable_name() -> None:
    names = [path.name for path in _repo_files()]
    assert not [n for n in names if any(fnmatch.fnmatch(n, p) for p in _NEVER_COMMIT)]
