from pathlib import Path

import pytest

from tools.privacy import IDENT, Rejected, check_text, git, identity, main, scan_tree


@pytest.mark.parametrize(
    "value",
    [
        "someone" + "@" + "example.invalid",
        "09" + "12345678",
        "012345" + "678901",
        "ghp_" + "x" * 36,
        "pyrs_" + "x" * 43,
        "-----BEGIN " + "PRIVATE KEY-----",
        "/" + "home/" + "example/file",
        "password" + " = " + "'" + "x" * 12 + "'",
        "Co-" + "authored-by: test",
        "sensitive" + chr(0x200B) + "field",
    ],
)
def test_block_without_echo(value: str) -> None:
    with pytest.raises(Rejected) as exc:
        check_text(value)
    assert value not in str(exc.value)


def test_owner_only() -> None:
    assert IDENT == "GlocalBan <139624921+GlocalBan" + "@users.noreply.github.com>"
    with pytest.raises(Rejected):
        identity("PyRediSearch <project" + "@pyredisearch.invalid> 123 +0000")
    identity(IDENT + " 123 +0000")
    with pytest.raises(Rejected):
        identity(IDENT + " 123 +0700")
    with pytest.raises(Rejected):
        identity("Unexpected " + IDENT + " 123 +0000")
    check_text("FT.SEARCH dữ liệu")


def test_install_preserves_git_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    git("init", "-q")
    git("config", "user.name", "Example")
    git("config", "user.email", "example" + "@example.invalid")
    main(["install"])
    assert git("config", "user.name").strip() == b"Example"
    assert git("config", "user.email").strip() == b"example" + b"@example.invalid"


@pytest.mark.parametrize(
    "path",
    [
        "AGENTS.md",
        ".agents/memory/item.md",
        ".codex/config.toml",
        ".pyraof-abcd",
        "snap/db.aof.rewrite",
        "snapshot.aof.lock",
        "users.acl",
        "admin.token",
    ],
)
def test_local_files_stay_private(
    path: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ignore = Path(__file__).resolve().parents[2] / ".gitignore"
    monkeypatch.chdir(tmp_path)
    git("init", "-q")
    Path(".gitignore").write_bytes(ignore.read_bytes())
    local = Path(path)
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_text("local notes")
    git("add", "-f", "--", path)
    tree = git("write-tree").decode().strip()
    with pytest.raises(Rejected, match="restricted path"):
        scan_tree(tree, set())
    assert git("check-ignore", "--no-index", "--", path).decode().strip() == path
