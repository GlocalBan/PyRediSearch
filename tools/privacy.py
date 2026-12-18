"""Fail closed for unreviewed binaries, secrets and unexpected Git identities.

This is a local guardrail, not a classifier for arbitrary personal information.
Diagnostics intentionally omit the matching text and path.
"""

import hashlib
import os
import re
import subprocess
import sys
import unicodedata
from pathlib import Path, PurePosixPath

NAME = "GlocalBan"
EMAIL = f"139624921+{NAME}@users.noreply.github.com"
IDENT = f"{NAME} <{EMAIL}>"
LEGACY_TIP = "7157ae3625b744f1b8aab979434fe10cab4cdd4f"
LEGACY_IDENT = "PyRediSearch <project" + "@pyredisearch.invalid>"
LOCAL_ONLY = re.compile(r"(?i)(^|/)(?:AGENTS\.md|\.agents|\.codex)(?:/|$)")
APPROVED = {
    "docs/dashboard.png": {
        "f60ce4c9a80bd1fd442bc3f26ca895863099626c848178096d45ca7f8d49838e",
        "850b8b91b6159e659a71a1e9aa72bf0efe62b4dc17970c76cb17262b02036377",
    },
    "docs/dashboard-mobile.png": {
        "d14d9e98097d7fd08ff299c5af813ad438505e8239b47ef938eaff53b96517a3",
        "2c250331804e2b0a59e7521bac02cf1dbfebab67f15ede2965151679cfa5a209",
    },
}
DENIED = re.compile(
    r"(?i)(^|/)(?:\.env(?:\..*)?|\.ssh|\.aws|\.gnupg|\.netrc|\.git-credentials|private|"
    r"data|\.pyraof-.*|.*\.aof\..*|id_rsa|id_ed25519|.*(?:credential|secret).*|"
    r".*\.(?:env|aof|db|log|key|pem|acl|token|"
    r"sqlite3?|p12|pfx|bak|kdbx|bundle|zip))(?:/|$)"
)
RULES = {
    "email": r"[\w.+%'-]+@[\w-]+(?:\.[\w-]+)+",
    "account path": r"(?i)(?:/(?:home|Users|workspace/scratch)/|[a-z]:[\\/]Users[\\/])[^ /\r\n]+",
    "profile": r"(?i)(?:linkedin\.com/in/|facebook\.com/|chatgpt\.com/(?:share|library)\?)",
    "phone": r"(?<!\w)(?:\+?84|0)[ .-]?[35789](?:[ .-]?\d){8}(?!\w)",
    "international phone": r"(?<!\w)\+[1-9](?:[ .()-]?\d){9,14}(?!\w)",
    "identifier": r"(?<![\w.])\d{12}(?![\w.])",
    "private key": r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----",
    "database token": r"pyrs_[a-zA-Z0-9_-]{43}",
    "credential": r"(?:gh[pousr]_|github_pat_|sk-(?:proj-)?|xox[baprs]-)[\w-]{16,}|AKIA[A-Z0-9]{16}",
    "secret assignment": r"""(?i)\b(?:password|secret|token|api[_-]?key)\b['"]?\s*[:=]\s*['"][^'"\n]{5,}""",
    "authenticated URL": r"(?i)https?://[^/\s]+:[^/\s]+@",
    "attribution": r"(?im)^(?:co-authored-by|signed-off-by|reviewed-by|reported-by):",
}
PATTERNS = {label: re.compile(rule) for label, rule in RULES.items()}


class Rejected(ValueError):
    pass


def git(*args: str) -> bytes:
    return subprocess.check_output(("git", "--no-replace-objects", *args))


def check_text(text: str) -> None:
    normalized = unicodedata.normalize("NFKC", text)
    if any(unicodedata.category(ch) == "Cf" for ch in normalized):
        raise Rejected("invisible formatting")
    for label, pattern in PATTERNS.items():
        if pattern.search(normalized):
            raise Rejected(label)


def identity(raw: str, *, legacy: bool = False) -> None:
    expected = LEGACY_IDENT if legacy else IDENT
    if not re.fullmatch(re.escape(expected) + r" [0-9]+ \+0000", raw):
        raise Rejected("unexpected name, email or time zone. Use git project-commit")


def scan_tree(tree: str, seen: set[tuple[str, str]], *, legacy: bool = False) -> None:
    for item in git("ls-tree", "-rz", tree).split(b"\0"):
        if not item:
            continue
        meta, raw_path = item.split(b"\t", 1)
        mode, kind, oid = meta.decode().split()
        if mode not in {"100644", "100755"} or kind != "blob":
            raise Rejected("symlink or submodule")
        path = raw_path.decode("utf-8")
        if not legacy and LOCAL_ONLY.search(path):
            raise Rejected(f"restricted path in blob {oid[:10]}")
        if (path, oid) in seen:
            continue
        try:
            check_text(path)
            if DENIED.search(path) or "\n" in path:
                raise Rejected("restricted path")
            if int(git("cat-file", "-s", oid)) > 2 << 20:
                raise Rejected("large file")
            data = git("cat-file", "blob", oid)
            if path in APPROVED and hashlib.sha256(data).hexdigest() in APPROVED[path]:
                pass
            elif b"\0" in data or PurePosixPath(path).suffix.lower() in {".png", ".pdf", ".jpg"}:
                raise Rejected("unreviewed binary")
            else:
                check_text(data.decode("utf8"))
        except (Rejected, UnicodeError) as exc:
            reason = str(exc) if isinstance(exc, Rejected) else "binary or unsupported encoding"
            raise Rejected(f"{reason} in blob {oid[:10]}") from None
        seen.add((path, oid))


def audit(head: str) -> None:
    if git("rev-parse", "--is-shallow-repository").strip() != b"false":
        raise Rejected("full history required")
    if git("cat-file", "-t", head).strip() != b"commit":
        raise Rejected("expected commit")
    seen: set[tuple[str, str]] = set()
    commits = git("rev-list", head).decode().splitlines()
    # Only the immutable, already published history may use the initial identity and notes.
    published = (
        set(git("rev-list", LEGACY_TIP).decode().splitlines()) if LEGACY_TIP in commits else set()
    )
    for sha in commits:
        legacy = sha in published
        header, body = git("cat-file", "commit", sha).decode().split("\n\n", 1)
        for line in header.splitlines():
            field, value = line.split(" ", 1)
            if field in {"author", "committer"}:
                identity(value, legacy=legacy)
            elif field not in {"tree", "parent"}:
                raise Rejected("unreviewed commit metadata")
        check_text(body)
        scan_tree(sha, seen, legacy=legacy)
    print(f"Privacy checks passed on {len(commits)} commits and {len(seen)} file revisions.")


def main(argv: list[str]) -> None:
    op = argv[0] if argv else "audit"
    if op == "install":
        for key, value in (
            ("user.useConfigOnly", "true"),
            ("commit.gpgSign", "false"),
            ("core.hooksPath", ".githooks"),
            ("alias.project-commit", "!TZ=UTC git commit"),
        ):
            git("config", "--local", key, value)
    elif op == "pre-commit":
        for field in ("GIT_AUTHOR_IDENT", "GIT_COMMITTER_IDENT"):
            identity(git("var", field).decode().strip())
        scan_tree(git("write-tree").decode().strip(), set())
    elif op == "commit-msg":
        check_text(Path(argv[1]).read_text(encoding="utf8"))
    elif op == "pre-push":
        for raw in sys.stdin:
            _, local, remote, _ = raw.split()
            if remote != "refs/heads/main" or not re.fullmatch("[0-9a-f]{40,64}", local):
                raise Rejected("only project main is reviewed for publication")
            audit(local)
    elif op == "audit":
        audit("HEAD")
    else:
        raise Rejected("unknown mode")


if __name__ == "__main__":
    os.environ["GIT_NO_REPLACE_OBJECTS"] = "1"
    try:
        main(sys.argv[1:])
    except Rejected as exc:
        sys.exit(f"Privacy check blocked: {exc}")
    except (UnicodeError, OSError, subprocess.CalledProcessError, ValueError, IndexError):
        sys.exit("Privacy check blocked: incomplete or unreadable input")
