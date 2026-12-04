"""Domaine proposé quand une variante est suspecte (banc, 04/12/2026).

Un domaine copié des modalités observées ne contrôle rien. Celui-ci exclut les
graphies rares qui ressemblent à une modalité fréquente — et seulement dans une
colonne de MOTS : un vrai conn.log lu en CSV faisait passer `RSTRH`, des adresses
IP et les codes `history` pour des fautes.
"""
import asyncio

import pandas as pd

from app.services import agent_contrat
from app.services.contract import Contrat, ContratColonne
from app.services.contract_infer import variantes_suspectes
from app.services.reparer import Journal, nettoyer_le_texte

VILLES = ["Rabat"] * 60 + ["Fès"] * 40 + ["Agadir"] * 30


def test_faute_et_mojibake_sont_suspects():
    s = pd.Series(VILLES + ["Rbat", "FÃ¨s", "FÃ¨S", "RABAT"])
    assert variantes_suspectes(s) == {"Rbat": ("Rabat", "faute"),
                                      "FÃ¨s": ("Fès", "encodage"),
                                      "FÃ¨S": ("Fès", "encodage")}


def test_une_modalite_rare_sans_voisine_n_est_pas_suspecte():
    assert variantes_suspectes(pd.Series(VILLES + ["Tanger"])) == {}
    # assez fréquente : pas 10 fois moins que sa voisine
    assert variantes_suspectes(pd.Series(["Rabat"] * 50 + ["Rbat"] * 6)) == {}


def test_les_codes_ne_sont_jamais_suspects():
    assert variantes_suspectes(pd.Series(["RSTR"] * 50 + ["RSTRH"] * 4 + ["SF"] * 30)) == {}
    assert variantes_suspectes(pd.Series(["10.47.8.155"] * 50 + ["10.47.8.151"])) == {}
    assert variantes_suspectes(pd.Series(["ShADTdtR"] * 50 + ["ShADTdttR"])) == {}
    assert variantes_suspectes(pd.Series(["S"] * 500 + ["Q"] * 20 + ["C"] * 100)) == {}
    assert variantes_suspectes(pd.Series(["lot12a"] * 50 + ["lot12b"])) == {}


def test_un_domaine_ramene_la_casse_et_harmonise_ce_qui_est_dehors():
    df = pd.DataFrame({"v": ["Rabat", "rabat", "RABAT", "Rbat", "RBAT", "Fès"]})
    c = Contrat(colonnes=[ContratColonne("v", "category", domaine=["Fès", "Rabat"])])
    out = nettoyer_le_texte(df.copy(), c, Journal())
    assert out["v"].tolist()[:3] == ["Rabat"] * 3
    assert len(set(out["v"].tolist()[3:5])) == 1        # Rbat/RBAT réunis, pas corrigés
    assert out["v"].tolist()[3] in ("Rbat", "RBAT")


def _csv(villes):
    return ("id,ville\n" + "".join(f"{i},{v}\n" for i, v in enumerate(villes, 1))).encode("utf-8")


def test_bout_en_bout_les_suspectes_sont_nommees_et_pas_corrigees():
    r = asyncio.run(agent_contrat.run(_csv(VILLES + ["Rbat", "FÃ¨s"]), "v.csv", usage="modele"))
    hd = [v for v in r["rapport"]["violations"] if v["code"] == "hors_domaine"]
    assert hd and hd[0]["mesure"] == 2 and set(hd[0]["exemples"]) == {"Rbat", "FÃ¨s"}
    assert not r["contrat_tenu"]
    assert any("graphie(s) rare(s)" in a for a in r["arbitrages"])


def test_sans_suspecte_aucun_domaine_n_est_propose():
    r = asyncio.run(agent_contrat.run(_csv(VILLES + ["rabat"]), "v.csv", usage="modele"))
    col = next(c for c in r["contrat"]["colonnes"] if c["nom"] == "ville")
    assert col["domaine"] is None and r["contrat_tenu"]
