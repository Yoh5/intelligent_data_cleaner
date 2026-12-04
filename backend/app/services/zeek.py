"""Le format natif de Zeek : un journal qui déclare lui-même son contrat.

Un journal Zeek (`conn.log`, `dns.log`…) n'est pas un CSV. C'est un texte
tabulé qui s'ouvre sur des lignes `#` : le séparateur, la façon d'écrire
« non renseigné » (`#unset_field`), puis `#fields` et `#types` — le nom et le
**type déclaré** de chaque colonne.

Partout ailleurs dans ce projet, le contrat est *inféré* : on regarde les
données et on propose. Ici il n'y a rien à deviner, et deviner serait une
faute : `id.resp_p` est un `port`, donc un entier entre 0 et 65535, et le juger
à l'écart interquartile (ce que faisait l'inférence : « 65534 hors de
l'intervalle plausible ») n'a aucun sens. On **traduit** donc la déclaration
du fichier, et la passe vérifie le journal contre ce qu'il dit de lui-même.

Trois choses que le format impose et qu'on respecte :

- **le marqueur de vide est celui du fichier**, lu dans `#unset_field` ;
- **la casse n'est jamais une faute de frappe** : `history` vaut `ShADTdtr` ou
  `ShADTdtR` selon qui a envoyé le paquet. Aucune colonne de texte d'un journal
  Zeek ne voit ses graphies fusionnées ;
- **tout est lu en texte** : l'horodatage `1521911721.255387` garde ses six
  décimales, que la lecture en flottant arrondirait ;
- **un texte se prend à la lettre** : pas d'autre marqueur de vide que celui du
  fichier, pas d'espace rogné. Trente-quatre journaux réels ont montré que la
  liste générale vidait l'URI `/` et l'algorithme `none`.

Ce que le fichier ne déclare pas, et qu'on mesure donc : quelles colonnes
peuvent être vides, et si `uid` identifie une ligne (vrai pour `conn.log`,
faux pour `dns.log` ou `http.log`, qui ont plusieurs lignes par connexion).
"""
from __future__ import annotations

import gzip
import io
import ipaddress
import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from app.services import contract_infer
from app.services.contract import Contrat, ContratColonne

_GZIP = b"\x1f\x8b"

#: Les noms que Zeek donne à ses identifiants : `uid` (connexion), `fuid`
#: (fichier), `id`. Une colonne unique qui porte un tel nom est adoptée comme
#: clé ; une colonne unique qui n'en porte pas est seulement proposée.
_IDENTIFIANT = re.compile(r"(^|_)f?u?id$")
#: Les types qui mesurent au lieu de nommer. Un horodatage unique l'est
#: jusqu'au jour où deux événements tombent dans la même microseconde.
_MESURES = frozenset({"time", "interval", "double", "count", "int", "port", "bool"})


@dataclass
class Entete:
    """Ce que le journal déclare avant sa première ligne de données."""
    separateur: str = "\t"
    non_renseigne: str = "-"
    vide: str = "(empty)"
    chemin: str = ""
    champs: List[str] = field(default_factory=list)       # noms d'origine
    types: Dict[str, str] = field(default_factory=dict)   # nom normalisé -> type Zeek
    #: "tsv" (types déclarés par `#types`) ou "json" (types inférés).
    format: str = "tsv"
    #: JSON seulement : d'où vient le type de chaque colonne — "table" (champ
    #: standard de Zeek) ou "valeurs" (type des valeurs JSON).
    sources: Dict[str, str] = field(default_factory=dict)


class TropVolumineux(ValueError):
    """Le journal dépasse la taille admise une fois décompressé."""


def _decompresser(contenu: bytes, max_octets: Optional[int] = None) -> bytes:
    """Décompresse, **par morceaux et sous plafond** quand on en donne un.

    Un fichier compressé ne dit pas sa taille réelle : soixante mégaoctets de
    zéros tiennent en soixante kilo-octets. Une route qui décompresserait
    d'un bloc laisserait un envoi minuscule faire allouer au serveur ce qu'il
    veut. La commande, elle, lit des fichiers locaux et ne donne pas de plafond.
    """
    if contenu[:2] != _GZIP:
        if max_octets is not None and len(contenu) > max_octets:
            raise TropVolumineux(f"journal de {len(contenu) / 1048576:.0f} Mo pour un "
                                 f"maximum de {max_octets / 1048576:.0f} Mo")
        return contenu
    if max_octets is None:
        return gzip.decompress(contenu)
    morceaux, total = [], 0
    with gzip.open(io.BytesIO(contenu), "rb") as g:
        while True:
            bloc = g.read(1024 * 1024)
            if not bloc:
                break
            total += len(bloc)
            if total > max_octets:
                raise TropVolumineux(
                    f"journal de plus de {max_octets / 1048576:.0f} Mo une fois "
                    f"décompressé : au-delà de ce qu'une requête traite")
            morceaux.append(bloc)
    return b"".join(morceaux)


def _debut(contenu: bytes, n: int) -> bytes:
    if contenu[:2] == _GZIP:
        with gzip.open(io.BytesIO(contenu), "rb") as g:
            return g.read(n)
    return contenu[:n]


#: Ce qui distingue une ligne de journal Zeek d'un JSON quelconque : un
#: horodatage `ts` ET un nom que seul Zeek emploie.
_MARQUES_ZEEK = ("uid", "fuid", "id.orig_h", "_path", "id.resp_h")


def est_zeek_json(contenu: bytes, nom: str = "") -> bool:
    """Une ligne JSON par événement (`LogAscii::use_json=T`), avec `ts` et un
    nom de champ propre à Zeek. On ne lit que la première ligne.

    Sans `ts` (`loaded_scripts.log` n'a qu'un champ, `name`), seul le nom du
    fichier peut trancher : accepté si c'est un type de journal connu et que
    toutes les clés sont des champs de ce journal."""
    try:
        debut = _debut(contenu, 65536).decode("utf-8", errors="replace").lstrip("\ufeff")
        premiere = next((l for l in debut.split("\n") if l.strip()), "")
        d = json.loads(premiere)
    except Exception:
        return False
    if not isinstance(d, dict) or not d:
        return False
    from app.services import zeek_champs
    if "ts" not in d:
        attendus = zeek_champs.CHAMPS.get(_chemin_depuis_nom(nom))
        return bool(attendus) and set(d) <= set(attendus)
    if any(k in d for k in _MARQUES_ZEEK):
        return True
    # `capture_loss`, `stats`… n'ont ni `uid` ni adresse : on reconnaît alors
    # les noms eux-mêmes — la majorité doivent être des champs Zeek connus.
    return sum(k in zeek_champs.NOMS for k in d) >= max(2, len(d) / 2)


def est_zeek(contenu: bytes, nom: str = "") -> bool:
    """Un journal Zeek : TSV ouvert sur `#separator`, ou JSON ligne à ligne.
    On ne décompresse que le début."""
    try:
        if _debut(contenu, 16).startswith(b"#separator"):
            return True
    except Exception:
        return False
    return est_zeek_json(contenu, nom)


def _separateur(valeur: str) -> str:
    """`\\x09` -> tabulation : le séparateur est écrit en échappement."""
    valeur = valeur.strip()
    if valeur.startswith("\\x") and len(valeur) == 4:
        return chr(int(valeur[2:], 16))
    return valeur or "\t"


def lire(contenu: bytes, max_octets: Optional[int] = None, nom: str = "",
         table: Optional[Dict[str, str]] = None,
         listes: Optional[Dict[str, List[str]]] = None) -> Tuple[pd.DataFrame, Entete]:
    """Le journal en DataFrame de **texte**, et son en-tête.

    Les noms de colonnes passent par la normalisation du chargeur
    (`id.orig_h` -> `id_orig_h`), pour que le contrat, le rapport et la base
    qui recevra les données parlent des mêmes noms.

    Un journal JSON passe par `lire_json` et sort sous la même forme ; `nom`
    (le nom du fichier) y sert d'indice de type de journal (`conn.json`).
    """
    from app.services.profiler import DataProfiler

    texte = _decompresser(contenu, max_octets).decode("utf-8", errors="replace")
    if texte.lstrip("\ufeff \t\r\n").startswith("{"):
        return lire_json(texte, nom, table, listes)
    e = Entete()
    types_bruts: List[str] = []
    donnees: List[str] = []
    for ligne in texte.split("\n"):
        ligne = ligne.rstrip("\r")
        if not ligne:
            continue
        if not ligne.startswith("#"):
            donnees.append(ligne)
            continue
        if ligne.startswith("#separator"):
            e.separateur = _separateur(ligne[len("#separator"):])
            continue
        cle, _, reste = ligne.partition(e.separateur)
        if cle == "#unset_field":
            e.non_renseigne = reste
        elif cle == "#empty_field":
            e.vide = reste
        elif cle == "#path":
            e.chemin = reste
        elif cle == "#fields":
            e.champs = reste.split(e.separateur)
        elif cle == "#types":
            types_bruts = reste.split(e.separateur)

    manque = [n for n, v in (("#fields", e.champs), ("#types", types_bruts)) if not v]
    if manque:
        raise ValueError(f"journal Zeek incomplet : ligne(s) {', '.join(manque)} absente(s) "
                         f"de l'en-tête — sans elles le fichier ne déclare pas son contrat")
    if len(e.champs) != len(types_bruts):
        raise ValueError(f"journal Zeek incohérent : {len(e.champs)} champs déclarés "
                         f"pour {len(types_bruts)} types")
    if not donnees:
        raise ValueError("Fichier vide : le journal Zeek ne contient aucune ligne de données")

    n = len(e.champs)
    lignes = [l.split(e.separateur) for l in donnees]
    for i, l in enumerate(lignes):
        if len(l) != n:
            raise ValueError(f"ligne de données {i + 1} : {len(l)} champs pour {n} déclarés "
                             f"— journal tronqué ou séparateur présent dans une valeur")

    noms = [str(c) for c in DataProfiler._sanitize_columns(pd.Index(e.champs))]
    e.types = dict(zip(noms, types_bruts))
    df = pd.DataFrame(lignes, columns=noms, dtype=object)
    # Le non-renseigné DÉCLARÉ devient un vrai vide ; rien d'autre.
    df = df.mask(df == e.non_renseigne)
    return df, e


# --------------------------------------------------------------------------- #
# Le même journal écrit en JSON (issue #3)
# --------------------------------------------------------------------------- #
class _Entier(str):
    """Un entier JSON gardé dans son écriture d'origine."""


class _Flottant(str):
    """Un flottant JSON gardé dans son écriture d'origine : `1521911721.255387`
    ne doit pas perdre une décimale en passant par un double."""


_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$")
#: Forme d'un horodatage ISO 8601 tel que Zeek l'écrit avec
#: `LogAscii::json_timestamps=JSON::TS_ISO8601`. Gardé en texte : le convertir
#: effacerait le fuseau (`Z`), que le reste de la chaîne n'a nulle part ailleurs.
FORME_ISO = _ISO.pattern


def _texte(v: Any) -> Optional[str]:
    """Une valeur JSON écrite comme le TSV de Zeek l'écrirait."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "T" if v else "F"
    if isinstance(v, list):
        return ",".join(_texte(x) or "" for x in v) if v else "(empty)"
    if isinstance(v, dict):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def _est_ip(v: str) -> bool:
    try:
        ipaddress.ip_address(v)
        return True
    except ValueError:
        return False


def type_depuis_valeurs(champ: str, valeurs: List[Any]) -> str:
    """Le type Zeek que les valeurs JSON d'un champ permettent d'affirmer.

    Moins que `#types` : `enum` et `string` s'écrivent pareil, et `count` ne se
    distingue de `int` que si un négatif apparaît. Le nom aide pour les ports
    (`id.orig_p`) et les horodatages (`ts`).
    """
    vus = [v for v in valeurs if v is not None]
    if not vus:
        return "string"
    if all(isinstance(v, bool) for v in vus):
        return "bool"
    if all(isinstance(v, _Entier) for v in vus):
        if champ.endswith("_p") or champ.endswith("port"):
            return "port"
        return "int" if any(v.startswith("-") for v in vus) else "count"
    if all(isinstance(v, (_Entier, _Flottant)) for v in vus):
        return "time" if champ == "ts" or champ.endswith("_ts") else "double"
    if all(isinstance(v, list) for v in vus):
        return "vector[string]"
    if all(isinstance(v, str) and not isinstance(v, (_Entier, _Flottant)) for v in vus):
        if all(_est_ip(v) for v in vus):
            return "addr"
        if all(_ISO.match(v) for v in vus):
            return "time_iso"
    return "string"


_NUMERIQUES_ZEEK = frozenset({"count", "int", "port", "time", "interval", "double"})


def _compatible(type_zeek: str, valeurs: List[Any]) -> bool:
    """Les valeurs JSON peuvent-elles porter le type de la table ?"""
    vus = [v for v in valeurs if v is not None]
    if type_zeek in _NUMERIQUES_ZEEK:
        return all(isinstance(v, (_Entier, _Flottant)) for v in vus)
    if type_zeek == "bool":
        return all(isinstance(v, bool) for v in vus)
    return True


def lire_json(texte: str, nom: str = "", table: Optional[Dict[str, str]] = None,
              listes: Optional[Dict[str, List[str]]] = None) -> Tuple[pd.DataFrame, Entete]:
    """Un journal Zeek JSON, sous la même forme que `lire` (texte, mêmes noms).

    Ce que le format change, et comment on le rend :

    - **pas de `#types`** : le type vient de la table des champs standard
      (`zeek_champs`), sinon des valeurs JSON — et `Entete.sources` dit lequel,
      pour que le rapport le dise ;
    - **un champ non renseigné est absent** (ou `null`) : il devient un vide,
      comme le `-` du TSV ;
    - les nombres gardent leur écriture d'origine, les booléens deviennent `T` /
      `F`, une liste vide `(empty)` et une liste des valeurs jointes par `,` —
      l'écriture du TSV, pour que le reste de la chaîne ne change pas.
    """
    from app.services import zeek_champs
    from app.services.profiler import DataProfiler

    table = zeek_champs.TABLE if table is None else table
    listes = zeek_champs.CHAMPS if listes is None else listes
    objets: List[Dict[str, Any]] = []
    for i, ligne in enumerate(texte.lstrip("\ufeff").split("\n")):
        if not ligne.strip():
            continue
        try:
            d = json.loads(ligne, parse_int=_Entier, parse_float=_Flottant)
        except json.JSONDecodeError as e:
            raise ValueError(f"journal Zeek JSON : ligne {i + 1} illisible ({e.msg})")
        if not isinstance(d, dict):
            raise ValueError(f"journal Zeek JSON : ligne {i + 1} n'est pas un objet")
        objets.append(d)
    if not objets:
        raise ValueError("Fichier vide : le journal Zeek ne contient aucune ligne de données")

    chemin = str(objets[0].get("_path") or _chemin_depuis_nom(nom))
    # Un champ non renseigné dans TOUTES les lignes n'apparaît jamais en JSON :
    # sa colonne disparaissait (`fuid` d'analyzer.log, 5 000 lignes). Pour un
    # type de journal connu, on part de sa liste de champs, dans son ordre.
    champs: List[str] = list(listes.get(chemin, []))
    vus = set(champs)
    for d in objets:
        for k in d:
            if k not in vus:
                vus.add(k)
                champs.append(k)
    e = Entete(non_renseigne="", chemin=chemin, champs=champs, format="json")
    noms = [str(c) for c in DataProfiler._sanitize_columns(pd.Index(champs))]
    colonnes = {}
    for champ, nom_col in zip(champs, noms):
        valeurs = [d.get(champ) for d in objets]
        connu = table.get(f"{chemin}:{champ}") or table.get(champ)
        if connu and not _compatible(connu, valeurs):
            # La table dit `time` (un nombre d'époque), les valeurs sont des
            # dates ISO (`json_timestamps=TS_ISO8601`) : convertir viderait toute
            # la colonne. Les valeurs l'emportent, et la note le dira.
            connu = None
        if connu:
            e.types[nom_col], e.sources[nom_col] = connu, "table"
        else:
            e.types[nom_col] = type_depuis_valeurs(champ, valeurs)
            e.sources[nom_col] = "valeurs"
        colonnes[nom_col] = [_texte(v) for v in valeurs]
    df = pd.DataFrame(colonnes, columns=noms, dtype=object)
    df = df.where(df.notna(), None)
    return df, e


def _chemin_depuis_nom(nom: str) -> str:
    """`conn.json`, `conn.04:00:00-05:00:00.log.gz` -> `conn`."""
    base = nom.replace("\\", "/").rsplit("/", 1)[-1]
    return base.split(".", 1)[0] if base else ""


def construire_listes(journaux: List[Tuple[str, List[str], List[str]]]) -> Dict[str, List[str]]:
    """Les champs de chaque type de journal, dans l'ordre de `#fields`."""
    return {chemin: list(champs) for chemin, champs, _ in journaux}


def construire_table(journaux: List[Tuple[str, List[str], List[str]]]) -> Dict[str, str]:
    """La table nom -> type à partir de journaux TSV (chemin, champs, types).

    Un nom qui garde le même type dans tous les journaux entre tel quel ; un
    nom ambigu (`host` : `addr` dans un journal, `string` dans un autre) entre
    sous la forme `chemin:nom`."""
    par_nom: Dict[str, Dict[str, str]] = {}
    for chemin, champs, types in journaux:
        for c, t in zip(champs, types):
            par_nom.setdefault(c, {})[chemin] = t
    table: Dict[str, str] = {}
    for c, par_chemin in sorted(par_nom.items()):
        if len(set(par_chemin.values())) == 1:
            table[c] = next(iter(par_chemin.values()))
        else:
            for chemin, t in sorted(par_chemin.items()):
                table[f"{chemin}:{c}"] = t
    return table


# --------------------------------------------------------------------------- #
# La déclaration du fichier, traduite en contrat
# --------------------------------------------------------------------------- #
def _colonne(nom: str, type_zeek: str) -> ContratColonne:
    """Un type Zeek -> ce que la colonne doit garantir.

    La casse est déclarée significative partout où le type est du texte : dans
    un journal, une graphie est un fait observé, pas une saisie à normaliser.
    """
    t = type_zeek.strip()
    if t == "port":
        return ContratColonne(nom, "integer", minimum=0, maximum=65535)
    if t == "count":
        return ContratColonne(nom, "integer", minimum=0)
    if t == "int":
        return ContratColonne(nom, "integer")
    if t in ("time", "interval", "double"):
        # Secondes, en nombre : `time` est une date d'époque, qu'on ne convertit
        # pas en calendrier — le fuseau n'est écrit nulle part dans le journal.
        # Aucune borne : ce sont des doubles SIGNÉS. Un `ntp.log` réel porte des
        # dispersions négatives et des horodatages d'avant 1970 ; exiger
        # « positif » le déclarait fautif sur une règle que le fichier n'écrit
        # nulle part. Seuls `count` et `port` sont bornés par leur définition.
        return ContratColonne(nom, "number")
    if t == "bool":
        return ContratColonne(nom, "boolean")
    if t == "time_iso":
        return ContratColonne(nom, "string", forme=FORME_ISO, casse_significative=True)
    if t == "addr":
        return ContratColonne(nom, "string", forme="ip", casse_significative=True)
    if t == "enum":
        return ContratColonne(nom, "category", casse_significative=True)
    # string, subnet, set[...], vector[...], et tout type à venir : du texte,
    # intouché.
    return ContratColonne(nom, "string", casse_significative=True)


def contrat(df: pd.DataFrame, entete: Entete,
            usage: str = contract_infer.USAGE_DEFAUT) -> Tuple[Contrat, List[str]]:
    """Le contrat que le journal déclare, complété par ce qu'il faut mesurer."""
    reglage = contract_infer.USAGES.get(usage, contract_infer.USAGES[contract_infer.USAGE_DEFAUT])
    if entete.format == "json":
        par_valeurs = sorted(n for n, src in entete.sources.items() if src == "valeurs")
        notes = [
            f"journal Zeek JSON « {entete.chemin or '?'} » : le JSON n'a pas de ligne "
            f"#types, donc les types sont INFÉRÉS, pas déclarés — "
            f"{len(entete.sources) - len(par_valeurs)} depuis la table des champs "
            f"standard de Zeek, {len(par_valeurs)} depuis les seules valeurs JSON"
            + (f" ({', '.join(f'{n} : {entete.types[n]}' for n in par_valeurs[:8])}"
               f"{', …' if len(par_valeurs) > 8 else ''})" if par_valeurs else "")
            + ". Les valeurs JSON ne distinguent pas `enum` de `string`, ni `count` de "
              "`int` sans négatif : à vérifier pour ces champs-là. Un champ absent ou "
              "null est non renseigné ; un texte comme « / » ou « none » reste une "
              "valeur, et les espaces en bordure sont gardés.",
        ]
    else:
        notes = [
            f"journal Zeek « {entete.chemin or '?'} » : les types viennent de la ligne "
            f"#types du fichier, ils ne sont pas inférés. Le non-renseigné est "
            f"« {entete.non_renseigne} », comme le fichier le déclare, et c'est le seul : "
            f"un texte comme « / », « none » ou « NULL » reste une valeur, et les "
            f"espaces en bordure sont gardés.",
        ]
    colonnes: List[ContratColonne] = []
    n = len(df)
    for nom in df.columns:
        cc = _colonne(nom, entete.types.get(nom, "string"))
        # Aucune correction d'aberrante : dans un journal, la valeur extrême
        # est souvent l'incident.
        cc.politique_aberrantes = "signaler"
        taux = float(df[nom].isna().mean()) if n else 0.0
        if taux > 0:
            # Le format ne dit pas quels champs sont facultatifs : on le
            # mesure, et on ne comble rien — un champ non renseigné l'est.
            cc.nullable, cc.taux_nul_max = True, min(1.0, round(taux + 0.01, 4))
        else:
            cc.nullable, cc.taux_nul_max = False, 0.0
        cc.imputation_max = 0.0
        colonnes.append(cc)

    ct = Contrat(colonnes=colonnes, usage=usage,
                 lignes_perdues_max=float(reglage["lignes_perdues_max"]),
                 imputation_max=0.0,
                 cle_exigee=bool(reglage["exige_cle"]),
                 # Un texte de journal se prend à la lettre : `/`, `none` ou
                 # `NULL` y sont des valeurs observées, et l'indentation de
                 # `loaded_scripts` aussi. Le seul vide est celui que le
                 # fichier déclare, déjà posé à la lecture.
                 marqueurs_vides=[], espaces_significatifs=True)
    vides = sorted(c.nom for c in colonnes if c.nullable)
    if vides:
        notes.append(f"champ(s) parfois non renseigné(s), laissés vides et jamais "
                     f"comblés : {', '.join(vides)}.")

    pleines = [c for c in df.columns if n and not df[c].isna().any()]
    uniques = [c for c in pleines if df[c].is_unique]
    # Adoptée d'office : seulement une colonne dont le NOM dit qu'elle
    # identifie (`uid`, `fuid`, `id`) et dont le type n'est pas une mesure.
    # Sur un journal de trois lignes tout est unique ; `referrer` ne devient
    # pas une clé pour autant.
    nommees = sorted((c for c in uniques if _IDENTIFIANT.search(c)
                      and entete.types.get(c, "string").strip() not in _MESURES),
                     key=lambda c: (c != "uid", list(df.columns).index(c)))
    if nommees:
        ct.cle_primaire = [nommees[0]]
        for cc in colonnes:
            if cc.nom == nommees[0]:
                cc.unique = True
    elif ct.cle_exigee:
        notes.append(
            "aucune clé adoptée : `uid` est absent ou répété (normal pour dns.log "
            f"ou http.log, qui ont plusieurs lignes par connexion), alors que "
            f"« {reglage['libelle']} » en exige une.")
        # Ce que le fichier ne réfute pas : une colonne unique sans nom
        # d'identifiant, sinon la plus petite combinaison.
        ct.cles_candidates = ([[c] for c in uniques][:contract_infer.CLE_PROPOSITIONS]
                              if n > 1 else [])
        if not ct.cles_candidates:
            ct.cles_candidates = contract_infer.cles_composites(df, pleines)
        if ct.cles_candidates:
            notes.append(contract_infer.note_cles(ct.cles_candidates, reglage["libelle"]))
    return ct, notes
