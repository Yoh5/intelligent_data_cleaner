"""Sentinelles numériques (`-999`, `9999`) : signalées seules, vidées seulement si déclarées.

Banc, série dure (04/12/2026) : la passe gardait `-999` et `9999` comme des âges.
UCI Adult a fixé la règle d'isolement : `hours_per_week = 99` (85 lignes) est un
plafond de saisie contigu aux vraies valeurs, pas un inconnu.
"""
import asyncio
import csv
import io
import subprocess
import sys
from pathlib import Path

import pandas as pd

from app.services import agent_contrat
from app.services.contract import sentinelles_numeriques

AGES = [str(20 + i % 50) for i in range(200)]


def test_regle():
    assert sentinelles_numeriques(pd.Series(AGES + ["-999", "-999", "9999", "9999"]))[0] == 4
    assert sentinelles_numeriques(pd.Series(AGES + ["9999"])) == (0, [])          # pas répétée
    assert sentinelles_numeriques(pd.Series(AGES + ["99", "99"])) == (0, [])      # dans la plage
    plafond = [str(30 + i % 69) for i in range(300)] + ["99"] * 40                # 30..98 puis 99
    assert sentinelles_numeriques(pd.Series(plafond)) == (0, [])                   # contiguë : plafond
    assert sentinelles_numeriques(pd.Series(AGES + ["MAD 14", "-999", "-999"]))[0] == 2  # colonne texte
    assert sentinelles_numeriques(pd.Series([True, False] * 20)) == (0, [])


def _csv():
    lignes = ["id,age"] + [f"{i},{a}" for i, a in enumerate(AGES + ["-999", "9999", "-999", "9999"], 1)]
    return ("\n".join(lignes) + "\n").encode()


def test_signalees_sans_rien_vider():
    r = asyncio.run(agent_contrat.run(_csv(), "a.csv", usage="modele"))
    v = [x for x in r["rapport"]["violations"] if x["code"] == "sentinelle_numerique"]
    assert v and set(v[0]["exemples"]) == {"-999", "9999"} and not r["contrat_tenu"]
    sortie = list(csv.reader(io.StringIO(__import__("base64").b64decode(r["csv_base64"]).decode())))
    assert sum(1 for l in sortie[1:] if l[1] in ("-999", "9999", "-999.0", "9999.0")) == 4


def test_declarees_elles_deviennent_des_vides_sans_destruction():
    r = asyncio.run(agent_contrat.run(_csv(), "a.csv", usage="modele",
                                      sentinelles={"age": ["-999", "9999"]}))
    codes = {x["code"] for x in r["rapport"]["violations"]}
    assert "sentinelle_numerique" not in codes and "valeurs_detruites" not in codes
    sortie = list(csv.reader(io.StringIO(__import__("base64").b64decode(r["csv_base64"]).decode())))
    assert not any(l[1] in ("-999", "9999", "-999.0", "9999.0") for l in sortie[1:])


def _cli(*args):
    racine = Path(__file__).resolve().parents[1]
    return subprocess.run([sys.executable, "-m", "app.cli", "check", *args],
                          cwd=racine, capture_output=True, text=True, encoding="utf-8")


def test_cli(tmp_path):
    f = tmp_path / "a.csv"
    f.write_bytes(_csv())
    assert _cli(str(f), "--usage", "modele").returncode == 1
    assert _cli(str(f), "--usage", "modele", "--sentinelles", "age=-999,9999").returncode == 0
    assert _cli(str(f), "--sentinelles", "inconnue=-999").returncode == 2
    assert _cli(str(f), "--sentinelles", "age=abc").returncode == 2
    assert _cli(str(f), "--sentinelles", "age").returncode == 2
