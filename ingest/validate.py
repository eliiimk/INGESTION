"""Règles de qualité appliquées avant l'entrée en staging."""
from datetime import datetime

ETATS = {"open", "closed"}
FORMAT_DATE = "%Y-%m-%dT%H:%M:%SZ"


def _raisons(item: dict) -> list[str]:
    raisons = []
    # R1 : id obligatoire, entier
    i = item.get("id")
    if not isinstance(i, int) or isinstance(i, bool):
        raisons.append(f"R1 id absent ou non entier ({i!r})")
    # R2 : state dans une liste de valeurs permises
    if item.get("state") not in ETATS:
        raisons.append(f"R2 state hors {sorted(ETATS)} ({item.get('state')!r})")
    # R3 : created_at est une vraie date
    try:
        datetime.strptime(item.get("created_at") or "", FORMAT_DATE)
    except (ValueError, TypeError):
        raisons.append(f"R3 created_at invalide ({item.get('created_at')!r})")
    # R4 : title non vide
    titre = item.get("title")
    if not isinstance(titre, str) or not titre.strip():
        raisons.append("R4 title absent ou vide")
    return raisons


def partitionner(items: list) -> tuple[list[dict], list[tuple[dict, str]]]:
    """Renvoie (valides, [(objet, raisons)])."""
    valides, rejets = [], []
    for item in items:
        if not isinstance(item, dict):
            rejets.append(({"valeur": item}, "R0 objet non JSON-objet"))
            continue
        raisons = _raisons(item)
        if raisons:
            rejets.append((item, " ; ".join(raisons)[:500]))
        else:
            valides.append(item)
    return valides, rejets