"""Une quantité livrée en texte bloque les usages base et modèle (banc, série dure, 04/12/2026).

Avant : devant `MAD 29` et `1 234.56`, le contrat reculait la colonne sur `string`,
la sortie tenait ce contrat reculé, et l'usage « modèle » se disait « tenu 100/100 ».
"""
import asyncio

import pandas as pd

from app.services import agent_contrat
from app.services.contract import Contrat, ContratColonne, nombres_habilles, verify


def _csv(valeurs):
    lignes = ["id,montant"] + [f"{i},\"{v}\"" for i, v in enumerate(valeurs, 1)]
    return ("\n".join(lignes) + "\n").encode("utf-8")


MONTANTS = ["12.5", "MAD 29", "1 234.56", "7", "88.1", "7.65 €"] * 10


def test_la_mesure_separe_quantites_et_codes():
    assert nombres_habilles(["12.5", "MAD 29", "1 234.56", "7"])[0] == 2
    # Online Retail, StockCode : des références, pas des quantités. Reculer y est juste.
    assert nombres_habilles(["15044", "15044B", "85123A", "22"]) == (0, [])
    assert nombres_habilles(["(1200)", "5"]) == (0, [])          # convention comptable : non tranchée ici
    assert nombres_habilles(["12 kg", "3 kg"]) == (0, [])        # aucun nombre nu : peut-être un libellé
    assert nombres_habilles(["12", "40"]) == (0, [])             # rien d'habillé


def test_violation_bloquante_seulement_si_le_contrat_l_exige():
    df = pd.DataFrame({"montant": ["12.5", "MAD 29", "7"]})
    cc = [ContratColonne("montant", "string")]
    r = verify(df, Contrat(colonnes=cc, quantites_typees=True))
    v = [x for x in r.violations if x.code == "quantite_en_texte"]
    assert v and v[0].bloquante and "MAD 29" in v[0].exemples
    assert not [x for x in verify(df, Contrat(colonnes=cc)).violations if x.code == "quantite_en_texte"]


def test_un_ancien_contrat_json_se_relit():
    d = Contrat(colonnes=[ContratColonne("a")]).to_dict()
    d.pop("quantites_typees")
    assert Contrat.from_dict(d).quantites_typees is False


def test_bout_en_bout_par_usage():
    octets = _csv(MONTANTS)
    for usage, attendu in (("modele", True), ("base", True), ("tableau", False), ("jointure", False)):
        r = asyncio.run(agent_contrat.run(octets, "m.csv", usage=usage))
        codes = {v["code"] for v in r["rapport"]["violations"]}
        assert ("quantite_en_texte" in codes) is attendu, usage
        if attendu:
            assert not r["contrat_tenu"]


def test_une_colonne_de_codes_n_est_pas_bloquee():
    octets = _csv(["15044", "15044B", "85123A", "22", "71053"] * 10)
    r = asyncio.run(agent_contrat.run(octets, "codes.csv", usage="modele"))
    assert "quantite_en_texte" not in {v["code"] for v in r["rapport"]["violations"]}


def test_milliers_a_la_francaise_issue_1():
    """`1 200,5`, `1 200,5` (U+202F) et `1.200,5` sont des nombres habillés : sans la
    décimale virgule, une seule de ces cellules faisait dire « pas une colonne de
    nombres » et `montant` n'était plus nommé (banc, 04/12/2026)."""
    n, _ = nombres_habilles(["12.5", "1 200,5", "1\u202f200,5", "1.200,5", "7"])
    assert n == 3
    octets = _csv(["12.5", "1.200,5", "8 197,6", "7", "88.1"] * 10)
    r = asyncio.run(agent_contrat.run(octets, "m.csv", usage="modele"))
    assert "quantite_en_texte" in {v["code"] for v in r["rapport"]["violations"]}
