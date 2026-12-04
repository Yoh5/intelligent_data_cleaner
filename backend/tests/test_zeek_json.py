"""Journaux Zeek écrits en JSON (`LogAscii::use_json=T`) — issue #3.

`tests/donnees/conn.log` et `conn.json` portent les mêmes cinq événements (ceux de
`test_zeek.py`), le second écrit comme Zeek l'écrit en JSON : champ non renseigné
omis, booléens `true`/`false`. Mesure sur 34 journaux réels : `bench/zeek_json.py`.
"""
import asyncio
import base64
import csv
import io
import json
import subprocess
import sys
from pathlib import Path

from app.services import agent_contrat, zeek

ICI = Path(__file__).resolve().parent
TSV = (ICI / "donnees" / "conn.log").read_bytes()
JSON = (ICI / "donnees" / "conn.json").read_bytes()


def _passe(contenu, nom, usage="base"):
    return asyncio.run(agent_contrat.run(contenu, nom, usage=usage))


def _cellules(res):
    return list(csv.reader(io.StringIO(base64.b64decode(res["csv_base64"]).decode(), newline="")))


def test_reconnu_et_rien_d_autre():
    assert zeek.est_zeek(JSON) and zeek.est_zeek(__import__("gzip").compress(JSON))
    assert not zeek.est_zeek(b'{"ts": 1, "nom": "x", "prix": 3}\n')            # JSON quelconque
    assert not zeek.est_zeek(b'{"name": "a.zeek"}\n')                          # sans ts ni nom de fichier
    assert zeek.est_zeek(b'{"name": "a.zeek"}\n', "loaded_scripts.json")       # le nom du fichier tranche
    assert not zeek.est_zeek(b'{"name": "a", "x": 1}\n', "loaded_scripts.json")


def test_meme_contrat_et_meme_verdict_qu_en_tsv():
    for usage in ("base", "tableau", "modele"):
        t, j = _passe(TSV, "conn.log", usage), _passe(JSON, "conn.json", usage)
        cols = lambda r: [(c["nom"], c["type"], c["minimum"], c["maximum"], c["forme"],
                           c["nullable"], c["unique"]) for c in r["contrat"]["colonnes"]]
        assert cols(t) == cols(j), usage
        assert t["contrat"]["cle_primaire"] == j["contrat"]["cle_primaire"]
        assert (t["contrat_tenu"], t["score_apres"]) == (j["contrat_tenu"], j["score_apres"]), usage


def test_aucune_cellule_reecrite():
    t, j = _cellules(_passe(TSV, "conn.log")), _cellules(_passe(JSON, "conn.json"))
    assert t == j


def test_le_rapport_dit_que_les_types_sont_inferes():
    notes = " ".join(_passe(JSON, "conn.json")["arbitrages"])
    assert "INFÉRÉS, pas déclarés" in notes
    seul = _passe(JSON, "inconnu.json")["arbitrages"][0]       # journal de type inconnu
    assert "depuis les seules valeurs JSON" in seul


def test_champ_jamais_renseigne_garde_sa_colonne():
    """Un champ absent de toutes les lignes n'existe pas en JSON : sans la liste
    des champs du journal, `fuid` d'analyzer.log disparaissait."""
    js = b'{"ts":1.5,"cause":"violation","analyzer_kind":"protocol","analyzer_name":"RDP","uid":"Cx"}\n' * 3
    df, e = zeek.lire(js, nom="analyzer.json")
    assert "fuid" in df.columns and df["fuid"].isna().all()
    assert list(df.columns)[:6] == ["ts", "cause", "analyzer_kind", "analyzer_name", "uid", "fuid"]


def test_horodatage_iso_garde_tel_quel():
    lignes = [{"ts": f"2018-03-24T17:15:2{i}.255387Z", "uid": f"C{i}", "id.orig_h": "10.0.0.1"}
              for i in range(5)]
    contenu = ("\n".join(json.dumps(l) for l in lignes) + "\n").encode()
    r = _passe(contenu, "x.json", "tableau")
    assert _cellules(r)[1][0] == "2018-03-24T17:15:20.255387Z"     # le fuseau n'est pas perdu
    assert r["contrat_tenu"]


def test_cli():
    racine = ICI.parent
    for f in ("conn.log", "conn.json"):
        p = subprocess.run([sys.executable, "-m", "app.cli", "check", str(ICI / "donnees" / f),
                            "--usage", "base", "--json"], cwd=racine, capture_output=True,
                           text=True, encoding="utf-8")
        assert p.returncode in (0, 1), p.stderr
        yield_ = json.loads(p.stdout)
        if f == "conn.log":
            attendu = (p.returncode, yield_["contrat_tenu"] if "contrat_tenu" in yield_ else None)
        else:
            assert (p.returncode, yield_.get("contrat_tenu")) == attendu
