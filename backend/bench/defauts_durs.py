"""La série DURE : des défauts qu'une passe simple ne sait pas réparer sans comprendre.

Même principe que `defauts.py` (chaque coup est nommé et localisé, une seule
réparation juste, connue d'avance), mais des défauts plus proches de vrais
exports abîmés. Écrits et figés le 04/12/2026 AVANT toute mesure, avec leurs
prévisions (voir `bench/README.md`).

| défaut          | rôles touchés           | ce qui est écrit                 | réparation juste      |
|-----------------|-------------------------|----------------------------------|-----------------------|
| milliers        | nombre ≥ 1000           | `1 234.56`, `1,234.56`,          | `1234.56`             |
|                 |                         | `1 234,56`, `1 234,56`, `1.234,56` |               |
| unite           | nombre                  | `123.45 €`, `MAD 123.45`         | `123.45`              |
| sentinelle      | inconnu d'une colonne   | `-999`, `9999`                   | une cellule vide      |
|                 | entière ou numérique    |                                  |                       |
| faute           | catégorie (≥ 5 lettres) | `Rbat`, `Tagner` (une lettre     | la graphie canonique  |
|                 |                         | perdue ou deux inversées)        |                       |
| mojibake        | catégorie, texte        | `FÃ¨s` (UTF-8 relu en Latin-1)   | `Fès`                 |
| quasi_doublon   | ligne entière           | une copie dont une catégorie a   | une seule ligne       |
|                 |                         | changé de casse ou d'espaces     |                       |

Les pièges restent intacts : codes à zéro initial, identifiants, booléens,
valeurs extrêmes vraies — et désormais les **catégories rares mais justes**,
qu'une correction de fautes trop zélée réécrirait.
"""
from __future__ import annotations

from typing import List, Tuple

import numpy as np
import pandas as pd

from bench.defauts import TAUX, TAUX_DOUBLON, Echantillon
from bench.donnees import Verite

SENTINELLES = ("-999", "9999")


def _faute(val: str, rng: np.random.Generator) -> str:
    i = int(rng.integers(1, len(val) - 2))          # jamais la première lettre
    # Inverser deux lettres identiques (« rr » de Marrakech) ne change rien :
    # le banc comptait alors un défaut sur une cellule intacte (corrigé le 04/12/2026,
    # trouvé par la comparaison avec GE et Pandera). On perd une lettre à la place.
    if rng.random() < .5 or val[i] == val[i + 1]:
        return val[:i] + val[i + 1:]                # une lettre perdue
    return val[:i] + val[i + 1] + val[i] + val[i + 2:]   # deux lettres inversées


def abimer_durs(v: Verite, graine: int = 11) -> Echantillon:
    rng = np.random.default_rng(graine)
    brut = v.table.copy()
    id_col = next(c for c, r in v.roles.items() if r == "id")
    pris = set()
    defauts: List[Tuple[str, str, str]] = []

    def tirer(col: str, eligibles) -> np.ndarray:
        libres = np.array([i for i in eligibles if (i, col) not in pris], dtype=int)
        k = int(round(len(libres) * TAUX))
        if not k:
            return np.array([], dtype=int)
        choisis = rng.choice(libres, k, replace=False)
        for i in choisis:
            pris.add((int(i), col))
        return choisis

    def noter(i, col, d):
        defauts.append((v.table.at[i, id_col], col, d))

    for col, role in v.roles.items():
        s = v.table[col]
        presents = np.flatnonzero(s.notna().to_numpy())
        absents = np.flatnonzero(s.isna().to_numpy())

        if col in v.nullables and role in ("entier", "nombre") and len(absents):
            for j, i in enumerate(absents):
                if j % 2:
                    brut.at[i, col] = SENTINELLES[(j // 2) % 2]
                    pris.add((int(i), col))
                    noter(i, col, "sentinelle")
                else:
                    brut.at[i, col] = ""

        if role == "nombre":
            grands = [i for i in presents if abs(float(s.iat[i])) >= 1000]
            for i in tirer(col, grands):
                x = str(s.iat[i])
                ent, _, dec = x.partition(".")
                signe = "-" if ent.startswith("-") else ""
                ent = ent.lstrip("-")
                groupes = []
                while ent:
                    groupes.insert(0, ent[-3:])
                    ent = ent[:-3]
                # Cinq écritures réelles (issue #1) : décimale point avec espace ou
                # virgule de milliers ; décimale virgule avec espace, espace fine
                # insécable (U+202F) ou point de milliers.
                sep, virgule = [(" ", "."), (",", "."), (" ", ","),
                                (" ", ","), (".", ",")][int(rng.integers(5))]
                brut.at[i, col] = signe + sep.join(groupes) + (virgule + dec if dec else "")
                noter(i, col, "milliers")
            for i in tirer(col, presents):
                x = str(s.iat[i])
                brut.at[i, col] = f"{x} €" if rng.random() < .5 else f"MAD {x}"
                noter(i, col, "unite")

        if role == "categorie":
            longues = [i for i in presents if len(str(s.iat[i])) >= 5]
            for i in tirer(col, longues):
                val = str(s.iat[i])
                brut.at[i, col] = _faute(val, rng)
                noter(i, col, "faute")

        if role in ("categorie", "texte"):
            accents = [i for i in presents if any(ord(ch) > 127 for ch in str(s.iat[i]))]
            for i in tirer(col, accents):
                val = str(s.iat[i])
                brut.at[i, col] = val.encode("utf-8").decode("latin-1")
                noter(i, col, "mojibake")

    brut = brut.where(brut.notna(), "")

    # Quasi-doublons : une copie de la ligne dont UNE catégorie diffère par la
    # casse ou des espaces de bord ; la ligne d'origine, elle, reste intacte.
    cats = [c for c, r in v.roles.items() if r == "categorie"]
    k = int(round(len(brut) * TAUX_DOUBLON))
    sources = rng.choice(len(brut), k, replace=False)
    copies = brut.iloc[sources].copy()
    for j in range(len(copies)):
        c = cats[j % len(cats)]
        val = str(copies.iat[j, copies.columns.get_loc(c)])
        copies.iat[j, copies.columns.get_loc(c)] = (val.upper() if j % 2 else f" {val}  ") if val else val
    brut = pd.concat([brut, copies], ignore_index=True)
    brut = brut.iloc[rng.permutation(len(brut))].reset_index(drop=True)

    resume = {}
    for _, _, d in defauts:
        resume[d] = resume.get(d, 0) + 1
    resume["quasi_doublon"] = k
    return Echantillon(v, brut, defauts, k, brut.to_csv(index=False).encode("utf-8"), graine, resume)
