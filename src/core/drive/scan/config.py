from core.drive.names import normalize_term


EXCLUDE_TERMS = [
    "modulistic",
    "document",
    "cedolino",
    "cedolini",
    "busta",
    "buste",
    "paga",
    "busta paga",
    "buste paga",
]
exclude_terms_normalized = [normalize_term(term) for term in EXCLUDE_TERMS]

