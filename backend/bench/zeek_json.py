"""Journaux Zeek en JSON (issue #3) : le contrat inféré vaut-il le contrat déclaré ?

Chaque journal TSV réel de `corpus-public/securite/zeek` (5 000 premières lignes)
est converti en JSON comme Zeek l'écrirait avec `LogAscii::use_json=T` (champ non
renseigné omis, booléen `true`/`false`, conteneur en liste, nombres tels quels),
puis comparé au même journal en TSV :

- colonne par colonne : même type de contrat, mêmes bornes, même forme ;
- verdict de la passe (usage `tableau`) identique ;
- chaque cellule livrée depuis le JSON vaut la cellule du TSV.

Trois régimes de typage : `valeurs` (sans table), `table_paire` (table construite
sur les journaux de rang pair, mesurée sur les impairs), `table_complete` (la table
livrée, construite sur les 34 — circulaire, donnée pour mémoire).

    python -m bench.zeek_json [--ecrire-table] [--json FICHIER]

`--ecrire-table` régénère `app/services/zeek_champs.py` depuis les 34 journaux.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import csv
import gzip
import io
import json
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Dict, List, Tuple

from app.services import agent_contrat, zeek

ZEEK = Path(__file__).resolve().parents[2] / "corpus-public" / "securite" / "zeek"
NUMERIQUES = {"count", "int", "port", "time", "interval", "double"}
_NOMBRE_JSON = re.compile(r"^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$")
LIGNES = 5000


def lire_tsv(p: Path, n: int = LIGNES) -> Tuple[bytes, str, List[str], List[str], List[List[str]]]:
    with gzip.open(p, "rb") as g:
        brut = b"".join(l for _, l in zip(range(n + 8), g))
    chemin, champs, types, lignes = "", [], [], []
    for l in brut.decode("utf-8", errors="replace").split("\n"):
        if l.startswith("#path"):
            chemin = l.split("\t")[1]
        elif l.startswith("#fields"):
            champs = l.split("\t")[1:]
        elif l.startswith("#types"):
            types = l.split("\t")[1:]
        elif l and not l.startswith("#"):
            lignes.append(l.split("\t"))
    return brut, chemin, champs, types, lignes


def _element(v: str, t: str) -> str:
    if t in NUMERIQUES and _NOMBRE_JSON.match(v):
        return v
    if t == "bool" and v in ("T", "F"):
        return "true" if v == "T" else "false"
    return json.dumps(v, ensure_ascii=False)


def tsv_vers_json(champs: List[str], types: List[str], lignes: List[List[str]]) -> bytes:
    """Ce que Zeek aurait écrit en JSON pour les mêmes événements."""
    sortie = []
    for l in lignes:
        morceaux = []
        for c, t, v in zip(champs, types, l):
            if v == "-":
                continue                               # non renseigné : omis
            interne = re.match(r"^(?:set|vector)\[(.+)\]$", t)
            if interne:
                elems = [] if v == "(empty)" else v.split(",")
                rendu = "[" + ",".join(_element(x, interne.group(1)) for x in elems) + "]"
            elif v == "(empty)":
                rendu = '""'
            else:
                rendu = _element(v, t)
            morceaux.append(f"{json.dumps(c)}:{rendu}")
        sortie.append("{" + ",".join(morceaux) + "}")
    return ("\n".join(sortie) + "\n").encode("utf-8")


def signature(cc: dict) -> tuple:
    return (cc["type"], cc["minimum"], cc["maximum"], cc["forme"])


def _egal(a: str, b: str, t: str) -> bool:
    """La cellule TSV `a` et la cellule livrée depuis le JSON `b`."""
    if a == "-":
        return b == ""
    if a == "(empty)":
        return b in ("", "(empty)")
    if t in NUMERIQUES:
        try:
            return Decimal(a) == Decimal(b)
        except InvalidOperation:
            return a == b
    if t == "bool":
        return (a, b) in (("T", "True"), ("F", "False"), ("T", "T"), ("F", "F"))
    return a == b


def _entete(res) -> list:
    texte = base64.b64decode(res["csv_base64"]).decode("utf-8")
    return next(csv.reader(io.StringIO(texte, newline="")))


def cellules(res) -> list:
    texte = base64.b64decode(res["csv_base64"]).decode("utf-8")
    return list(csv.reader(io.StringIO(texte, newline="")))[1:]


def mesurer(fichiers: List[Path], paire: Tuple[Dict[str, str], Dict[str, List[str]]]) -> List[dict]:
    out = []
    for rang, p in enumerate(fichiers):
        brut, chemin, champs, types, lignes = lire_tsv(p)
        js = tsv_vers_json(champs, types, lignes)
        df_t, e_t = zeek.lire(brut)
        ct_t, _ = zeek.contrat(df_t, e_t, usage="tableau")
        attendu = {c["nom"]: signature(c) for c in ct_t.to_dict()["colonnes"]}
        ligne = {"journal": chemin, "rang": rang, "impair": rang % 2 == 1,
                 "champs": len(champs)}
        for regime, (table, listes) in (("valeurs", ({}, {})), ("table_paire", paire),
                                        ("table_complete", (None, None))):
            df_j, e_j = zeek.lire(js, nom=f"{chemin}.json", table=table, listes=listes)
            ct_j, _ = zeek.contrat(df_j, e_j, usage="tableau")
            obtenu = {c["nom"]: signature(c) for c in ct_j.to_dict()["colonnes"]}
            ecarts = [(n, e_t.types.get(n), e_j.types.get(n))
                      for n in attendu if obtenu.get(n) != attendu[n]]
            ligne[regime] = {"accord": len(attendu) - len(ecarts), "ecarts": ecarts}
        r_t = asyncio.run(agent_contrat.run(brut, f"{chemin}.log", usage="tableau"))
        r_j = asyncio.run(agent_contrat.run(js, f"{chemin}.json", usage="tableau"))
        # Par NOM de colonne : un champ jamais renseigné peut manquer au JSON.
        sortie = cellules(r_j)
        entete_j = _entete(r_j)
        noms_t = list(df_t.columns)
        pos = {n: entete_j.index(n) for n in noms_t if n in entete_j}
        changees = []
        for i, (la, lb) in enumerate(zip(lignes, sortie)):
            for j, a in enumerate(la):
                n = noms_t[j]
                b = lb[pos[n]] if n in pos else ""
                if not _egal(a, b, types[j]):
                    changees.append((i, champs[j], a, b))
        ligne["colonnes_absentes"] = [n for n in noms_t if n not in pos]
        ligne.update(tenu_tsv=r_t["contrat_tenu"], tenu_json=r_j["contrat_tenu"],
                     lignes=len(lignes), lignes_json=len(sortie),
                     cellules_changees=len(changees), exemples=changees[:3])
        print(chemin, {k: ligne[k]["accord"] for k in ("valeurs", "table_paire", "table_complete")},
              "/", len(champs), "tenu", ligne["tenu_tsv"], ligne["tenu_json"],
              "changées", len(changees), flush=True)
        out.append(ligne)
    return out


def table_depuis(fichiers: List[Path]):
    entetes = [lire_tsv(p, 0)[1:4] for p in fichiers]
    return zeek.construire_table(entetes), zeek.construire_listes(entetes)


def ecrire_table(fichiers: List[Path]) -> None:
    table, listes = table_depuis(fichiers)
    cible = Path(__file__).resolve().parents[1] / "app" / "services" / "zeek_champs.py"
    lignes = "\n".join(f"    {k!r}: {v!r}," for k, v in sorted(table.items()))
    lignes_c = "\n".join(f"    {k!r}: {v!r}," for k, v in sorted(listes.items()))
    cible.write_text(
        '"""Les champs standard de Zeek et leur type — de quoi typer un journal JSON.\n\n'
        "Généré par `python -m bench.zeek_json --ecrire-table` depuis les lignes `#fields`\n"
        f"et `#types` de {len(fichiers)} journaux réels (`corpus-public/securite/zeek`). Un nom\n"
        "qui change de type selon le journal (`host` : `addr` ou `string`) est rangé sous\n"
        "`journal:nom`. Ne pas éditer à la main.\n"
        '"""\n\nTABLE = {\n' + lignes + "\n}\n\n"
        "#: Les champs de chaque type de journal, dans l'ordre de `#fields`.\n"
        "CHAMPS = {\n" + lignes_c + "\n}\n\n"
        "#: Tous les noms de champs connus, pour reconnaître un journal JSON.\n"
        "NOMS = frozenset(c for cs in CHAMPS.values() for c in cs)\n", encoding="utf-8")
    print(f"{len(table)} entrées écrites dans {cible}")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--ecrire-table", action="store_true")
    a.add_argument("--json")
    args = a.parse_args()
    fichiers = sorted(ZEEK.glob("*.log.gz"))
    if args.ecrire_table:
        ecrire_table(fichiers)
        return
    resultats = mesurer(fichiers, table_depuis(fichiers[0::2]))
    if args.json:
        Path(args.json).write_text(json.dumps(resultats, ensure_ascii=False, indent=1, default=str),
                                   encoding="utf-8")


if __name__ == "__main__":
    main()
