from datetime import datetime, timezone


def _to_iso_utc(dt) -> str:
    """Convertit un datetime/pendulum/date en chaîne ISO-8601 UTC pour l'API GitHub."""
    if hasattr(dt, "in_timezone"):
        dt_utc = dt.in_timezone("UTC")
    elif isinstance(dt, datetime):
        dt_utc = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    else:
        dt_utc = datetime(dt.year, dt.month, dt.day, tzinfo=timezone.utc)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_between(start, end, repo: str, get_json_fn, token: str | None = None) -> list[dict]:
    """Récupère les issues/items mis à jour à partir de `start` (paramètre `since` GitHub)
    et filtre côté client sur `[start, end)` sans appeler `now()`."""
    since_iso = _to_iso_utc(start)
    end_dt = end if isinstance(end, datetime) else datetime(end.year, end.month, end.day, tzinfo=timezone.utc)
    if getattr(end_dt, "tzinfo", None) is not None:
        end_utc = end_dt.astimezone(timezone.utc)
    else:
        end_utc = end_dt.replace(tzinfo=timezone.utc)

    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    url = f"https://api.github.com/repos/{repo}/issues?state=all&since={since_iso}&per_page=100"
    data = get_json_fn(url, headers=headers) if "headers" in get_json_fn.__code__.co_varnames else get_json_fn(url)
    items = data if isinstance(data, list) else data.get("items", [])

    filtrees = []
    for item in items:
        updated_str = item.get("updated_at")
        if not updated_str:
            continue
        updated_dt = datetime.fromisoformat(updated_str.replace("Z", "+00:00"))
        start_dt = datetime.fromisoformat(since_iso.replace("Z", "+00:00"))
        if start_dt <= updated_dt < end_utc:
            filtrees.append(item)
    return filtrees