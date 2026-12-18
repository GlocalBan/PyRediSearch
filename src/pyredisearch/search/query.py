"""Unicode analysis and bounded recursive-descent query grammar."""

import re
from collections import Counter
from dataclasses import dataclass
from unicodedata import normalize


class SearchError(ValueError):
    pass


WORD = re.compile(r"[^\W_]+")
LEX = re.compile(r"[^\W_]+|\S")
INVALID = "ERR invalid search query"
OPS = {"AND", "OR", "NOT", "(", ")"}


# Apply only after parsing operators and normalizing the term, including Đ.
VARIANTS = {
    group[0]: group
    for group in (
        "aàáảãạăằắẳẵặâầấẩẫậ",
        "dđ",
        "eèéẻẽẹêềếểễệ",
        "iìíỉĩị",
        "oòóỏõọôồốổỗộơờớởỡợ",
        "uùúủũụưừứửữự",
        "yỳýỷỹỵ",
    )
}
FOLD = str.maketrans({char: base for base, group in VARIANTS.items() for char in group})


def text(data: bytes) -> str:
    try:
        return normalize("NFC", data.decode("utf-8"))
    except UnicodeDecodeError:
        raise SearchError("ERR expected UTF-8") from None


def term(word: str) -> str:
    token = normalize("NFC", word.casefold())
    if len(token) > 64 or not WORD.fullmatch(token):
        raise SearchError("ERR invalid term")
    return token


def analyze(data: bytes) -> Counter[str]:
    if len(data) > 65536:
        raise SearchError("ERR document too large")
    words = WORD.findall(text(data))
    if not words or len(words) > 4096:
        raise SearchError("ERR expected 1 to 4096 tokens")
    return Counter(map(term, words))


@dataclass(slots=True)
class Not:
    child: "Expr"


@dataclass(slots=True)
class Binary:
    op: str
    left: "Expr"
    right: "Expr"


type Expr = str | Not | Binary


class Query:
    def __init__(self, data: bytes, *, noaccents: bool = False) -> None:
        if len(data) > 8192:
            raise SearchError(INVALID)
        self.tokens = LEX.findall(text(data))
        if not 1 <= len(self.tokens) <= 64:
            raise SearchError(INVALID)
        self.folded: set[str] | None = set() if noaccents else None
        self.pos = 0
        self.root = self._or()
        if self.peek():
            raise SearchError(INVALID)

    def peek(self) -> str:
        return self.tokens[self.pos] if self.pos < len(self.tokens) else ""

    def take(self) -> str:
        token = self.peek()
        if not token:
            raise SearchError(INVALID)
        self.pos += 1
        return token

    def _or(self) -> Expr:
        left = self._and()
        while self.peek() == "OR":
            self.take()
            left = Binary("OR", left, self._and())
        return left

    def _and(self) -> Expr:
        left = self._unary()
        while self.peek() not in ("", "OR", ")"):
            if self.peek() == "AND":
                self.take()
            left = Binary("AND", left, self._unary())
        return left

    def _unary(self) -> Expr:
        token = self.take()
        if token == "NOT":
            return Not(self._unary())
        if token == "(":
            tree = self._or()
            if self.take() != ")":
                raise SearchError(INVALID)
            return tree
        if token in OPS:
            raise SearchError(INVALID)
        word = term(token)
        if self.folded is not None:
            word = word.translate(FOLD)
            self.folded.add(word)
        return word


def positive(node: Expr, negated: bool = False) -> set[str]:
    if isinstance(node, str):
        return set() if negated else {node}
    if isinstance(node, Not):
        return positive(node.child, not negated)
    return positive(node.left, negated) | positive(node.right, negated)
