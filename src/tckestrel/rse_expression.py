# Copyright European Organization for Nuclear Research (CERN) since 2012
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# The grammar and the left-to-right walk come from Rucio
# lib/rucio/core/rse_expression_parser.py. Resolution uses the matrix
# sites and the disk-RSE attributes prepare has already loaded.

"""Match matrix sites with a Rucio RSE expression."""

from __future__ import annotations

import abc
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

DEFAULT_RSE_ATTRIBUTE = r"([A-Za-z0-9]+([_-][A-Za-z0-9]+)*)"
RSE_ATTRIBUTE = r"([A-Za-z0-9\._-]+[=<>][A-Za-z0-9_-]+)"
PRIMITIVE = rf"(\(*({RSE_ATTRIBUTE}|{DEFAULT_RSE_ATTRIBUTE}|\*)\)*)"
UNION = rf"(\|{PRIMITIVE})"
INTERSECTION = rf"(\&{PRIMITIVE})"
COMPLEMENT = rf"(\\{PRIMITIVE})"
PATTERN = rf"^{PRIMITIVE}({UNION}|{INTERSECTION}|{COMPLEMENT})*"

_TRUE_VALUES = frozenset({"1", "true", "t", "yes"})


class ExpressionError(ValueError):
    """The RSE expression could not be parsed."""


@dataclass(frozen=True)
class RSESite:
    """One matrix site, the disk RSE prepare would read, and its attributes."""

    name: str
    rse: str
    attributes: Mapping[str, str]


class _Element(abc.ABC):
    @abc.abstractmethod
    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        """CMS site names in ``sites`` that this term selects."""


class _All(_Element):
    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        return {site.name for site in sites}


class _Equal(_Element):
    def __init__(self, key: str, value: str | bool = True) -> None:
        self.key = key
        self.value = value

    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        if self.value is True:
            return {site.name for site in sites if _bare_match(site, self.key)}
        wanted = str(self.value)
        return {
            site.name
            for site in sites
            if site.attributes.get(self.key) == wanted
        }


class _Compare(_Element):
    def __init__(self, key: str, value: str, *, larger: bool) -> None:
        self.key = key
        self.value = value
        self.larger = larger

    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        try:
            limit = float(self.value)
        except ValueError:
            return set()
        found: set[str] = set()
        for site in sites:
            raw = site.attributes.get(self.key)
            if raw is None:
                continue
            try:
                number = float(raw)
            except ValueError:
                continue
            if self.larger and number > limit:
                found.add(site.name)
            elif not self.larger and number < limit:
                found.add(site.name)
        return found


class _Operator(_Element):
    def __init__(self) -> None:
        self.left: _Element | None = None
        self.right: _Element | None = None

    def set_left(self, term: _Element) -> None:
        self.left = term

    def set_right(self, term: _Element) -> None:
        self.right = term

    def _sides(self, sites: Sequence[RSESite]) -> tuple[set[str], set[str]]:
        if self.left is None or self.right is None:
            raise ExpressionError("expression does not comply to RSE Expression syntax")
        return self.left.resolve(sites), self.right.resolve(sites)


class _Union(_Operator):
    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        left, right = self._sides(sites)
        return left | right


class _Intersect(_Operator):
    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        left, right = self._sides(sites)
        return left & right


class _Complement(_Operator):
    def resolve(self, sites: Sequence[RSESite]) -> set[str]:
        left, right = self._sides(sites)
        return left - right


def match_sites(expression: str, sites: Sequence[RSESite]) -> set[str]:
    """Site names selected by ``expression``. An empty match is an empty set."""
    return parse_expression(expression).resolve(sites)


def parse_expression(expression: str) -> _Element:
    """Parse ``expression``. Resolution is separate so config load can reject syntax.

    Controller expressions stay short. Evaluation walks the tree recursively,
    so a huge left-deep expression can reach Python's recursion limit.
    """
    text = expression.strip()
    _check_parentheses(text)
    match = re.match(PATTERN, text)
    if match is None or match.group() != text:
        raise ExpressionError("expression does not comply to RSE Expression syntax")
    element, _consumed = _resolve_term(text)
    return element


def _bare_match(site: RSESite, token: str) -> bool:
    folded = token.casefold()
    if site.name.casefold() == folded or site.rse.casefold() == folded:
        return True
    pnn = site.attributes.get("pnn")
    if pnn is not None and pnn.casefold() == folded:
        return True
    raw = site.attributes.get(token)
    return raw is not None and raw.strip().casefold() in _TRUE_VALUES


def _check_parentheses(expression: str) -> None:
    opened = 0
    for char in expression:
        if char == "(":
            opened += 1
        elif char == ")":
            opened -= 1
            if opened < 0:
                raise ExpressionError("Problem with parentheses.")
    if opened != 0:
        raise ExpressionError("Problem with parentheses.")


def _resolve_term(expression: str) -> tuple[_Element, str]:
    left: _Element | None = None
    operator: _Operator | None = None
    original = expression
    while True:
        if expression == "":
            if left is None:
                raise ExpressionError("expression does not comply to RSE Expression syntax")
            return left, original
        head = expression[0]
        if head == "(":
            inner = _extract_term(expression)
            term, _inner = _resolve_term(inner)
            expression = expression[len(inner) + 2 :]
            left, operator = _take(left, operator, term)
            continue
        if head == "\\":
            operator = _Complement()
            expression = expression[1:]
            continue
        if head == "&":
            operator = _Intersect()
            expression = expression[1:]
            continue
        if head == "|":
            operator = _Union()
            expression = expression[1:]
            continue
        term, token = _resolve_primitive(expression)
        expression = expression[len(token) :]
        left, operator = _take(left, operator, term)


def _take(
    left: _Element | None,
    operator: _Operator | None,
    term: _Element,
) -> tuple[_Element, None]:
    if left is None:
        return term, None
    if operator is None:
        raise ExpressionError("expression does not comply to RSE Expression syntax")
    operator.set_left(left)
    operator.set_right(term)
    return operator, None


def _resolve_primitive(expression: str) -> tuple[_Element, str]:
    match = re.match(PRIMITIVE, expression)
    if match is None:
        raise ExpressionError("expression does not comply to RSE Expression syntax")
    token = match.group()
    if "=" in token:
        key, value = token.split("=", 1)
        return _Equal(key, value), token
    if "<" in token:
        key, value = token.split("<", 1)
        return _Compare(key, value, larger=False), token
    if ">" in token:
        key, value = token.split(">", 1)
        return _Compare(key, value, larger=True), token
    if token == "*":
        return _All(), token
    return _Equal(token), token


def _extract_term(expression: str) -> str:
    opened = 0
    for index, char in enumerate(expression):
        if char == "(":
            opened += 1
        elif char == ")":
            opened -= 1
            if opened == 0:
                return expression[1:index]
    raise ExpressionError("Problem with parentheses.")
