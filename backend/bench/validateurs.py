"""Great Expectations et Pandera sur les échantillons du banc : que DÉTECTENT-ils ?

Ce ne sont pas des nettoyeurs : ils désignent des cellules, ils ne réparent rien.
On mesure donc, cellule par cellule, la part des cellules abîmées qu'ils désignent
(ligne + colonne) et le nombre de cellules saines désignées à tort. Prévisions
figées dans `bench/README.md` avant la première exécution.

Ces deux bibliothèques ne sont PAS des dépendances du projet. Lancer dans un
environnement à part :

    uv venv venv-valid && uv pip install --python venv-valid/... "pandas<3" numpy great_expectations pandera
    PYTHONPATH=backend venv-valid/.../python -m bench.validateurs --json backend/bench/resultats-validateurs.json

Trois régimes : `expert` (schéma écrit depuis la vérité, pour les deux outils),
`infere` (Pandera `infer_schema` sur un lot propre précédent ; GE 1.x n'a plus de
profileur). La passe sous contrat est mesurée par `bench.run`.
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import os
import time
import warnings
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Set, Tuple

import pandas as pd

from bench import donnees
from bench.defauts import abimer
from bench.defauts_durs import abimer_durs

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
warnings.filterwarnings("ignore")
logging.disable(logging.WARNING)

TITANIC = Path(__file__).resolve().parents[2] / "corpus-public" / "titanic.csv"
NOMBRE = r"^-?\d+(\.\d+)?$"
ENTIER = r"^-?\d+$"
DATE = r"^\d{4}-\d{2}-\d{2}$"

Designees = Set[Tuple[int, str]]           # (ligne, colonne)


def lire_texte(octets: bytes) -> pd.DataFrame:
    df = pd.read_csv(io.BytesIO(octets), dtype=str, keep_default_na=False)
    return df.replace("", pd.NA).astype(object).where(lambda d: d.notna(), None)


def _bornes(v, col):
    s = pd.to_numeric(v.table[col].dropna(), errors="raise")
    return float(s.min()), float(s.max())


# --------------------------------------------------------------------------- #
# Pandera
# --------------------------------------------------------------------------- #
def schema_pandera(v):
    import pandera.pandas as pa
    cols = {}
    for c, r in v.roles.items():
        nul = c in v.nullables
        if r == "id":
            cols[c] = pa.Column(int, coerce=True, unique=True)
        elif r == "code":
            cols[c] = pa.Column(str, pa.Check.str_matches(r"^\d{5}$"), nullable=nul)
        elif r in ("categorie", "booleen"):
            dom = sorted(v.table[c].dropna().unique())
            cols[c] = pa.Column(str, pa.Check.isin(dom), nullable=nul)
        elif r == "nombre":
            lo, hi = _bornes(v, c)
            cols[c] = pa.Column(float, pa.Check.in_range(lo, hi), coerce=True, nullable=nul)
        elif r == "entier":
            lo, hi = _bornes(v, c)
            cols[c] = pa.Column("Int64", pa.Check.in_range(lo, hi), coerce=True, nullable=nul)
        elif r == "date":
            cols[c] = pa.Column(str, pa.Check.str_matches(DATE), nullable=nul)
        else:
            cols[c] = pa.Column(str, nullable=nul)
    return pa.DataFrameSchema(cols)


def valider_pandera(schema, df) -> Tuple[Designees, Set[str]]:
    import pandera.pandas as pa
    try:
        schema.validate(df, lazy=True)
        return set(), set()
    except pa.errors.SchemaErrors as e:
        fc = e.failure_cases
    cellules, colonnes = set(), set()
    for _, l in fc.iterrows():
        col = l["column"]
        if l["index"] is None or pd.isna(l["index"]):
            if col is not None and not pd.isna(col):
                colonnes.add(str(col))
            continue
        cellules.add((int(l["index"]), str(col)))
    return cellules, colonnes


def schema_infere(v_precedent):
    import pandera.pandas as pa
    propre = pd.read_csv(io.StringIO(v_precedent.table.to_csv(index=False)))
    return pa.infer_schema(propre)


# --------------------------------------------------------------------------- #
# Great Expectations
# --------------------------------------------------------------------------- #
_GX = {}


def _batch(df):
    import great_expectations as gx
    if "def" not in _GX:
        ctx = gx.get_context(mode="ephemeral")
        try:
            from great_expectations.data_context.types.base import ProgressBarsConfig
            ctx.variables.progress_bars = ProgressBarsConfig(globally=False)
        except Exception:
            pass
        _GX["def"] = (ctx.data_sources.add_pandas("p").add_dataframe_asset("a")
                      .add_batch_definition_whole_dataframe("b"))
    return _GX["def"].get_batch(batch_parameters={"dataframe": df})


def attentes_gx(v):
    import great_expectations as gx
    E = gx.expectations
    out = []
    for c, r in v.roles.items():
        if c not in v.nullables:
            out.append(E.ExpectColumnValuesToNotBeNull(column=c))
        if r == "id":
            out += [E.ExpectColumnValuesToMatchRegex(column=c, regex=r"^\d+$"),
                    E.ExpectColumnValuesToBeUnique(column=c)]
        elif r == "code":
            out.append(E.ExpectColumnValuesToMatchRegex(column=c, regex=r"^\d{5}$"))
        elif r in ("categorie", "booleen"):
            out.append(E.ExpectColumnValuesToBeInSet(
                column=c, value_set=sorted(v.table[c].dropna().unique())))
        elif r in ("nombre", "entier"):
            lo, hi = _bornes(v, c)
            out += [E.ExpectColumnValuesToMatchRegex(column=c, regex=NOMBRE if r == "nombre" else ENTIER),
                    E.ExpectColumnValuesToBeBetween(column=c, min_value=lo, max_value=hi)]
        elif r == "date":
            out.append(E.ExpectColumnValuesToMatchRegex(column=c, regex=DATE))
    return out


def valider_gx(attentes, df) -> Tuple[Designees, Set[str]]:
    batch = _batch(df)
    cellules, colonnes = set(), set()
    for a in attentes:
        r = batch.validate(a, result_format={"result_format": "COMPLETE"})
        if r.success:
            continue
        idx = (r.result or {}).get("unexpected_index_list")
        if idx is None:
            colonnes.add(a.column)
            continue
        for i in idx:
            cellules.add((int(i), a.column))
    return cellules, colonnes


# --------------------------------------------------------------------------- #
# Mesure
# --------------------------------------------------------------------------- #
def mesurer(ech, df, cellules: Designees, colonnes: Set[str]) -> dict:
    v = ech.verite
    id_col = next(c for c, r in v.roles.items() if r == "id")
    ids = df[id_col].astype(str).str.strip().tolist()
    compte = pd.Series(ids).value_counts()
    doubles = set(compte[compte > 1].index)

    par_id_col: Dict[Tuple[str, str], bool] = {}
    for (i, c) in cellules:
        par_id_col[(ids[i], c)] = True

    par_famille = defaultdict(lambda: [0, 0])
    abimees = set()
    for (ident, col, fam) in ech.defauts:
        ident = str(ident)
        abimees.add((ident, col))
        par_famille[fam][1] += 1
        par_famille[fam][0] += bool(par_id_col.get((ident, col)))
    fam_dbl = "quasi_doublon" if "quasi_doublon" in ech.resume else "doublon"
    lignes_id = {i for (i, c) in cellules if c == id_col}
    vus = {ids[i] for i in lignes_id}
    par_famille[fam_dbl] = [len(doubles & vus), len(doubles)]

    faux = sum(1 for (i, c) in cellules
               if ids[i] not in doubles and (ids[i], c) not in abimees)
    return {"par_famille": {k: tuple(x) for k, x in par_famille.items()},
            "faux_positifs": faux, "colonnes_sans_cellule": sorted(colonnes)}


def verites(g):
    out = [("synthetique", donnees.synthetique(graine=g), donnees.synthetique(graine=g + 50))]
    if TITANIC.exists():
        out.append(("titanic", donnees.titanic(TITANIC, graine=g), donnees.titanic(TITANIC, graine=g + 50)))
    return out


def lancer(graines=(7, 8, 9)) -> List[dict]:
    lignes = []
    for g in graines:
        for jeu, v, v_prec in verites(g):
            sp, gx_att, inf = schema_pandera(v), attentes_gx(v), schema_infere(v_prec)
            if g == graines[0]:   # V0 : les schémas experts passent-ils sur la vérité ?
                vrai = lire_texte(v.table.to_csv(index=False).encode("utf-8"))
                for outil, f in (("pandera", lambda d: valider_pandera(sp, d)),
                                 ("gx", lambda d: valider_gx(gx_att, d))):
                    cel, col = f(vrai)
                    lignes.append({"V0": True, "jeu": jeu, "outil": outil,
                                   "cellules": len(cel), "colonnes": sorted(col),
                                   "exemples": sorted(cel)[:5]})
            for serie, f_ab in (("simple", abimer), ("durs", abimer_durs)):
                ech = f_ab(v, graine=g + 100)
                txt = lire_texte(ech.octets)
                defaut = pd.read_csv(io.BytesIO(ech.octets))
                for regime, outil, run, df in (
                        ("expert", "pandera", lambda d: valider_pandera(sp, d), txt),
                        ("expert", "gx", lambda d: valider_gx(gx_att, d), txt),
                        ("infere", "pandera", lambda d: valider_pandera(inf, d), defaut)):
                    t = time.perf_counter()
                    cel, col = run(df)
                    m = mesurer(ech, df, cel, col)
                    m.update(jeu=jeu, serie=serie, graine=g, regime=regime, outil=outil,
                             secondes=round(time.perf_counter() - t, 2))
                    lignes.append(m)
                    print(jeu, serie, g, regime, outil,
                          {k: f"{a}/{b}" for k, (a, b) in m["par_famille"].items()},
                          "faux", m["faux_positifs"], "col", m["colonnes_sans_cellule"], flush=True)
    return lignes


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--graines", type=int, nargs="+", default=[7, 8, 9])
    p.add_argument("--json")
    a = p.parse_args()
    lignes = lancer(tuple(a.graines))
    if a.json:
        Path(a.json).write_text(json.dumps(lignes, ensure_ascii=False, indent=1, default=str),
                                encoding="utf-8")


if __name__ == "__main__":
    main()
