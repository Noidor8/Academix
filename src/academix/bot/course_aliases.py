"""Resolves an explicit course query against the authorized catalog."""

from collections.abc import Mapping
import re
import unicodedata


_ALIASES = {
    "линал": "линейная алгебра",
    "матан": "математический анализ",
    "тервер": "теория вероятностей",
}


def _normalize(value: str) -> str:
    value = unicodedata.normalize("NFKC", value).casefold().replace("ё", "е")
    return " ".join(re.findall(r"[^\W_]+", value))


def parse(value: str) -> tuple[list[str], str] | None:
    """Reads course names from a first line prefixed with «Курсы:»."""
    first_line, _, request = value.partition("\n")
    prefix, separator, names = first_line.partition(":")
    if separator and _normalize(prefix) == "курсы":
        return [name.strip() for name in names.split(",")], request.strip()
    return None


def resolve(
    names: list[str], courses: Mapping[int, str],
) -> tuple[list[int], bool]:
    """Returns unique matches and whether any name needs clarification."""
    catalog = {chat_id: _normalize(title) for chat_id, title in courses.items()}
    selected = []
    needs_choice = False
    for name in names:
        query = _normalize(name)
        matches = [
            chat_id for chat_id, title in catalog.items() if title == query
        ]
        if not matches and query:
            phrase = _ALIASES.get(query, query)
            matches = [
                chat_id for chat_id, title in catalog.items()
                if f" {phrase} " in f" {title} "
            ]
        if len(matches) != 1:
            needs_choice = True
        elif matches[0] not in selected:
            selected.append(matches[0])
    return selected, needs_choice
