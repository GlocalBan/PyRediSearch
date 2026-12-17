import pytest

from tools.privacy import IDENT, Rejected, check_text, identity


@pytest.mark.parametrize(
    "value",
    [
        "someone" + "@" + "example.invalid",
        "09" + "12345678",
        "012345" + "678901",
        "ghp_" + "x" * 36,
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


def test_project_only() -> None:
    identity(IDENT + " 123 +0000")
    with pytest.raises(Rejected):
        identity(IDENT + " 123 +0700")
    with pytest.raises(Rejected):
        identity("Unexpected " + IDENT + " 123 +0000")
    check_text("FT.SEARCH dữ liệu")
