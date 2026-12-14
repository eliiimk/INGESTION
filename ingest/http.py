"""Appels HTTP avec retry et backoff. Ne connaît pas la base."""
import random
import time

import requests

MAX_TENTATIVES = 5
DELAI_MAX = 60


def get_with_retry(url: str, headers: dict | None = None) -> requests.Response:
    for tentative in range(1, MAX_TENTATIVES + 1):
        attente = None
        try:
            resp = requests.get(url, headers=headers, timeout=10)
        except (requests.ConnectionError, requests.Timeout) as e:
            erreur = str(e)
        else:
            if resp.ok:
                return resp
            erreur = f"HTTP {resp.status_code} : {resp.text[:300]}"
            if resp.status_code != 429 and resp.status_code < 500:
                raise requests.HTTPError(erreur, response=resp)  # définitif
            attente = resp.headers.get("Retry-After")

        if tentative == MAX_TENTATIVES:
            raise RuntimeError(f"Abandon après {tentative} tentatives : {erreur}")

        if attente and attente.isdigit():
            delai = int(attente)  # le serveur décide
        else:
            delai = min(2 ** (tentative - 1) + random.random(), DELAI_MAX)
        print(f"tentative {tentative} échouée ({erreur}), nouvel essai dans {delai:.1f} s")
        time.sleep(delai)


def get_json(url: str) -> dict:
    return get_with_retry(url).json()