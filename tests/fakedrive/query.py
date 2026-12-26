"""The files.list `q` search language (subset).

Supported terms, from the "Search query terms and operators" reference:

    name            =, !=, contains
    mimeType        =, !=, contains
    trashed         =, !=      (true/false)
    starred         =, !=
    sharedWithMe    =, !=
    'id' in parents
    'email' in owners / writers / readers
    modifiedTime, createdTime   <, <=, =, !=, >, >=  (RFC 3339)
    shortcutDetails.targetId    =, !=
    and / or / not, parentheses

Anything else is a 400 "Invalid Value" on q, as Drive returns for a query it
cannot parse. fullText, properties, appProperties, visibility and
viewedByMeTime are real terms the fake does not model; they also give 400 so
a test notices instead of silently matching everything.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, List, Optional, Tuple

from .errors import ApiError

_TOKEN_RE = re.compile(
    r"""
    \s*(?:
      (?P<str>'(?:[^'\\]|\\.)*')
     |(?P<op><=|>=|!=|=|<|>)
     |(?P<lp>\()
     |(?P<rp>\))
     |(?P<word>[A-Za-z_][A-Za-z0-9_.]*)
    )""",
    re.VERBOSE,
)


def _bad_query(detail: str = "") -> ApiError:
    return ApiError(400, "invalid", "Invalid Value", location="q", location_type="parameter")


@dataclass
class Tok:
    kind: str  # str, op, lp, rp, word
    value: str


def tokenize(q: str) -> List[Tok]:
    pos = 0
    toks: List[Tok] = []
    while pos < len(q):
        if q[pos:].strip() == "":
            break
        m = _TOKEN_RE.match(q, pos)
        if not m or m.end() == pos:
            raise _bad_query(q[pos:])
        pos = m.end()
        kind = m.lastgroup
        val = m.group(kind)
        if kind == "str":
            inner = val[1:-1]
            val = re.sub(r"\\(.)", r"\1", inner)
        toks.append(Tok(kind, val))
    return toks


# An evaluated predicate takes (ctx) where ctx exposes the file view.
Pred = Callable[[Any], bool]

STRING_TERMS = {"name", "mimeType"}
BOOL_TERMS = {"trashed", "starred", "sharedWithMe"}
DATE_TERMS = {"modifiedTime", "createdTime"}
COLLECTION_TERMS = {"parents", "owners", "writers", "readers"}
UNMODELLED_TERMS = {"fullText", "properties", "appProperties", "visibility", "viewedByMeTime", "memberCount", "organizerCount"}


class _Parser:
    def __init__(self, toks: List[Tok], parse_time: Callable[[str], float], name_ci: bool) -> None:
        self.toks = toks
        self.i = 0
        self.parse_time = parse_time
        self.name_ci = name_ci

    def peek(self) -> Optional[Tok]:
        return self.toks[self.i] if self.i < len(self.toks) else None

    def take(self) -> Tok:
        t = self.peek()
        if t is None:
            raise _bad_query("unexpected end")
        self.i += 1
        return t

    def is_word(self, w: str) -> bool:
        t = self.peek()
        return t is not None and t.kind == "word" and t.value.lower() == w

    def parse(self) -> Pred:
        p = self.parse_or()
        if self.peek() is not None:
            raise _bad_query("trailing")
        return p

    def parse_or(self) -> Pred:
        left = self.parse_and()
        while self.is_word("or"):
            self.take()
            right = self.parse_and()
            left = (lambda a, b: lambda c: a(c) or b(c))(left, right)
        return left

    def parse_and(self) -> Pred:
        left = self.parse_not()
        while self.is_word("and"):
            self.take()
            right = self.parse_not()
            left = (lambda a, b: lambda c: a(c) and b(c))(left, right)
        return left

    def parse_not(self) -> Pred:
        if self.is_word("not"):
            self.take()
            inner = self.parse_not()
            return lambda c: not inner(c)
        return self.parse_atom()

    def parse_atom(self) -> Pred:
        t = self.peek()
        if t is None:
            raise _bad_query("empty")
        if t.kind == "lp":
            self.take()
            p = self.parse_or()
            if self.take().kind != "rp":
                raise _bad_query(")")
            return p
        if t.kind == "str":
            # 'value' in <collection>
            value = self.take().value
            if not self.is_word("in"):
                raise _bad_query("in")
            self.take()
            coll = self.take()
            if coll.kind != "word" or coll.value not in COLLECTION_TERMS:
                raise _bad_query(coll.value)
            term = coll.value
            return lambda c: c.in_collection(term, value)
        if t.kind == "word":
            term = self.take().value
            if term in UNMODELLED_TERMS:
                raise _bad_query(term)
            nxt = self.peek()
            if term in BOOL_TERMS and (
                nxt is None or nxt.kind == "rp" or (nxt.kind == "word" and nxt.value.lower() in ("and", "or"))
            ):
                # A bare boolean term, as in the guide's example
                # "sharedWithMe and name contains 'hello'".
                return lambda c: c.bool_term(term)
            op_tok = self.take()
            if op_tok.kind == "word" and op_tok.value.lower() == "contains":
                op = "contains"
            elif op_tok.kind == "op":
                op = op_tok.value
            else:
                raise _bad_query(op_tok.value)
            val_tok = self.take()
            return self._comparison(term, op, val_tok)
        raise _bad_query(t.value)

    def _comparison(self, term: str, op: str, val: Tok) -> Pred:
        if term in BOOL_TERMS:
            if op not in ("=", "!=") or val.kind != "word" or val.value.lower() not in ("true", "false"):
                raise _bad_query(term)
            b = val.value.lower() == "true"
            eq = op == "="
            return lambda c: (c.bool_term(term) == b) == eq
        if term in STRING_TERMS:
            if val.kind != "str" or op not in ("=", "!=", "contains"):
                raise _bad_query(term)
            s = val.value
            if op == "contains":
                if term == "name":
                    return lambda c: _name_contains(c.string_term(term), s)
                return lambda c: s in c.string_term(term)
            ci = term == "name" and self.name_ci

            def eq_pred(c: Any) -> bool:
                v = c.string_term(term)
                return v.lower() == s.lower() if ci else v == s

            if op == "=":
                return eq_pred
            return lambda c: not eq_pred(c)
        if term in DATE_TERMS:
            if val.kind != "str" or op not in ("<", "<=", "=", "!=", ">", ">="):
                raise _bad_query(term)
            try:
                t = self.parse_time(val.value)
            except ValueError:
                raise _bad_query(term)
            ops = {
                "<": lambda a: a < t, "<=": lambda a: a <= t, "=": lambda a: a == t,
                "!=": lambda a: a != t, ">": lambda a: a > t, ">=": lambda a: a >= t,
            }
            f = ops[op]
            return lambda c: f(c.date_term(term))
        if term == "shortcutDetails.targetId":
            if val.kind != "str" or op not in ("=", "!="):
                raise _bad_query(term)
            s = val.value
            eq = op == "="
            return lambda c: (c.string_term(term) == s) == eq
        raise _bad_query(term)


def _name_contains(name: str, needle: str) -> bool:
    """Drive's documented behaviour: `name contains 'Hello'` matches
    'HelloWorld' but not 'WorldHello' (prefix matching). The fake matches a
    case-insensitive prefix of the whole name or of any word in it."""
    n = name.lower()
    s = needle.lower()
    if n.startswith(s):
        return True
    for word in re.split(r"[\s\-_.,()\[\]]+", n):
        if word.startswith(s):
            return True
    return False


def compile_query(q: Optional[str], parse_time: Callable[[str], float], name_ci: bool = True) -> Tuple[Pred, set]:
    """Compile q to a predicate. Also returns the set of terms used."""
    if q is None or q.strip() == "":
        return (lambda c: True), set()
    toks = tokenize(q)
    terms = {t.value for t in toks if t.kind == "word"}
    pred = _Parser(toks, parse_time, name_ci).parse()
    return pred, terms


def required_name(q: Optional[str]) -> Optional[str]:
    """The literal of a `name = '...'` term that every match of `q` must have,
    or None. Only a query that is a plain chain of terms joined by `and`
    (no `or`, `not` or parentheses) has one: then a file whose name differs
    from the literal (compared as `name =` compares it: case-insensitively
    when the fake is told to) cannot match, so files.list can skip it
    before it evaluates the rest of the query. That turns the lookup of one
    name in a folder of thousands from the full predicate on every file
    into one string comparison on every file. A query that does not parse
    has none (compile_query rejects it)."""
    if q is None or q.strip() == "":
        return None
    try:
        toks = tokenize(q)
    except ApiError:
        return None
    for t in toks:
        if t.kind in ("lp", "rp"):
            return None
        if t.kind == "word" and t.value.lower() in ("or", "not"):
            return None
    for i in range(len(toks) - 2):
        a, b, c = toks[i:i + 3]
        if a.kind == "word" and a.value == "name" and b.kind == "op" and b.value == "=" and c.kind == "str":
            return c.value
    return None
