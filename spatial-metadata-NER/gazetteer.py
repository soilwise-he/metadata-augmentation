"""Known European countries used to match keywords, which give the NER model too little context.
"""

from typing import Optional

EU_COUNTRIES = frozenset({
    "albania", "andorra", "austria", "belarus", "belgium",
    "bosnia and herzegovina", "bulgaria", "croatia", "cyprus",
    "czechia", "denmark", "estonia", "finland", "france",
    "germany", "greece", "hungary", "iceland", "ireland",
    "italy", "latvia", "liechtenstein", "lithuania", "luxembourg",
    "macedonia", "malta", "moldova", "monaco", "montenegro",
    "netherlands", "norway", "poland", "portugal", "romania",
    "russia", "san marino", "serbia", "slovakia", "slovenia",
    "spain", "sweden", "switzerland", "turkey", "ukraine",
    "united kingdom",
})

# Variant -> canonical name; keys must be lowercase.
EU_COUNTRY_ALIASES = {
    "bundesrepublik deutschland": "germany",
    "deutschland": "germany",
    "czech republic": "czechia",
    "cesko": "czechia",
    "españa": "spain",
    "espana": "spain",
    "spanien": "spain",
    "finnland": "finland",
    "suomi": "finland",
    "italia": "italy",
    "italien": "italy",
    "nederland": "netherlands",
    "the netherlands": "netherlands",
    "russian federation": "russia",
    "russie": "russia",
    "uk": "united kingdom",
    "u.k.": "united kingdom",
    "great britain": "united kingdom",
    "britain": "united kingdom",
    "north macedonia": "macedonia",
    "fyrom": "macedonia",
    "bosnia": "bosnia and herzegovina",
    "republic of moldova": "moldova",
    "hellas": "greece",
    "hellenic republic": "greece",
}


def canonical_country(text: str) -> Optional[str]:
    """Canonical country name if the whole text names a known country, else None."""
    name = text.strip().lower()
    name = EU_COUNTRY_ALIASES.get(name, name)
    return name if name in EU_COUNTRIES else None
