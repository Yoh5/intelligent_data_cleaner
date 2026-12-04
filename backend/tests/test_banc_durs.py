"""La série dure du banc : chaque famille est bien injectée, la vérité n'est pas touchée,
et l'interaction mojibake → casse porteuse trouvée le 04/12/2026 reste visible."""
from bench import donnees
from bench.defauts_durs import abimer_durs
from app.services.contract import casse_porteuse


def test_chaque_famille_est_injectee_et_la_verite_intacte():
    v = donnees.synthetique(graine=7)
    avant = v.table.copy()
    e = abimer_durs(v, graine=107)
    for famille in ("milliers", "unite", "sentinelle", "faute", "mojibake", "quasi_doublon"):
        assert e.resume.get(famille), famille
    assert v.table.equals(avant)
    assert len(e.brut) == len(v.table) + e.doublons


def test_un_seul_mojibake_rend_la_casse_de_toute_la_colonne_porteuse():
    """Constat du banc (graine 9) : à corriger un jour, mais tant que ce test passe,
    la colonne ville n'est pas harmonisée dès qu'un `FÃ¨s` y côtoie un `FÃ¨S`."""
    assert casse_porteuse(["Rabat", "RABAT", "Fès"]) is False
    assert casse_porteuse(["Rabat", "RABAT", "FÃ¨s", "FÃ¨S"]) is True


def test_une_faute_change_toujours_la_valeur():
    for g in (7, 8, 9):
        v = donnees.synthetique(graine=g)
        e = abimer_durs(v, graine=g + 100)
        verite = v.table.set_index("id")["ville"]
        brut = e.brut.set_index("id")["ville"]
        for i, c, d in e.defauts:
            if d == "faute":
                assert verite[i] not in set(brut.loc[[i]]), i
