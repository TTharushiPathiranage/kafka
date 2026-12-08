"""Decide whether a piece of text is about the tracked topic."""
import re

from app import config


def _phrase_regex(phrase: str) -> re.Pattern:
    # "chester bennington" also matches "Chester  Bennington" and "#ChesterBennington"
    words = [re.escape(w) for w in phrase.lower().split()]
    return re.compile(r"(?<![\w])#?" + r"\s*".join(words) + r"(?![\w])", re.IGNORECASE)


class Matcher:
    def __init__(self, terms=None, pairs=None):
        terms = config.TRACK_TERMS if terms is None else terms
        pairs = config.CONTEXT_PAIRS if pairs is None else pairs
        self._terms = [(t, _phrase_regex(t)) for t in terms]
        self._pairs = [((a, _phrase_regex(a)), (b, _phrase_regex(b))) for a, b in pairs]
        # Cheap pre-check: skip the regexes for the ~99.9% of posts that cannot match.
        self._quick = {t.lower().split()[0] for t in terms} | {a.lower().split()[0] for a, _ in pairs}

    def matched_terms(self, text: str) -> list[str]:
        """Return the terms that matched (empty list = not about the topic)."""
        if not text:
            return []
        lower = text.lower()
        if not any(q in lower for q in self._quick):
            return []
        hits = [term for term, rx in self._terms if rx.search(text)]
        for (a, rx_a), (b, rx_b) in self._pairs:
            if rx_a.search(text) and rx_b.search(text):
                hits.append(f"{a}+{b}")
        return hits

    def matches(self, text: str) -> bool:
        return bool(self.matched_terms(text))
