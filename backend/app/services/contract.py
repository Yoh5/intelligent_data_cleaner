"""Contrat de données — ce que la donnée doit garantir, et la vérification de ces
garanties **indépendamment du nettoyeur**.

## Pourquoi ce module existe

L'ancienne fonction objectif (`quality.score_from_analysis`) partait de 100 et
retranchait une pénalité par problème **détecté par notre propre profileur**.
L'agent n'optimisait donc pas « la donnée est utilisable » mais « mon profileur
ne se plaint plus ». Mesuré sur un CSV de 430 lignes, ça donnait 100/100 avec :

- le mot « inconnu » imputé dans 247 lignes sur 400 (c'était le mode de la
  colonne, et `inconnu` n'est pas dans `MISSING_PATTERNS`) ;
- `Rabat` et `rabat` toujours distincts (aucun contrôle de casse n'existe) ;
- un tiers de `note` écrasé sur la médiane, en masse ponctuelle ;
- toutes les colonnes rendues en texte.

Un score ne peut pas arbitrer son propre nettoyage. **Un contrat, si** : il est
déclaré avant, vérifié après, et ses contrôles sont des mesures sur le
DataFrame — ils ne consultent jamais la liste de problèmes du profileur.

## Ce qu'un contrat déclare

Par colonne : un type, la nullité tolérée, l'unicité, un domaine ou une plage.
Globalement : une clé primaire, et un **budget de perte d'information** (lignes
supprimables, taux d'imputation admissible). Ce dernier point est ce qui empêche
de « nettoyer » en détruisant : imputer un tiers d'une variable par sa médiane
n'est pas un nettoyage, et le contrat le refuse par défaut.

## Ce que la vérification rend

`verify()` rend un rapport à deux faces, et les deux comptent :

- **`violations`** — ce qui ne tient pas, chacune mesurée et chiffrée ;
- **`satisfait`** — ce qui tient, énoncé. C'est le livrable qu'un data engineer
  remet : non pas « c'est propre », mais « voici ce qui est désormais garanti ».

Déterministe, sans réseau, sans LLM.
"""
from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import re

import numpy as np
import pandas as pd

#: Marqueurs de vide rencontrés dans de vraies données. Sur-ensemble de
#: `DataProfiler.MISSING_PATTERNS`, qui connaît `Unknown` mais pas `inconnu` —
#: l'oubli qui a permis d'imputer un marqueur de vide 247 fois en le prenant
#: pour une modalité. Un contrôle de contrat doit être plus large que le
#: chargeur, justement parce que c'est lui qui rattrape ce que le chargeur rate.
MARQUEURS_VIDES = frozenset({
    "", "-", "--", "---", "?", "??", "???", ".", "/",
    "na", "n/a", "n.a.", "nan", "null", "none", "nil", "nd", "n.d.",
    "missing", "unknown", "not available", "not applicable", "undefined",
    "inconnu", "inconnue", "non renseigne", "non renseigné", "non precise",
    "non précisé", "neant", "néant", "vide", "aucun", "aucune", "ras", "sans",
})

def marqueurs_de(contrat: Optional["Contrat"]) -> frozenset:
    """Les marqueurs de vide qui valent pour ce contrat.

    La liste générale est faite pour des fichiers saisis à la main, où `none`
    ou `/` veulent dire « rien ». Dans un journal, ce sont des valeurs : `/`
    est l'URI la plus demandée d'un `http.log` (vidée 6 175 fois sur un fichier
    réel), `none` l'algorithme de compression de SSH. Un contrat peut donc
    déclarer sa propre liste ; `None` garde la liste générale, `[]` dit que
    seule une cellule réellement vide est vide.
    """
    if contrat is None or contrat.marqueurs_vides is None:
        return MARQUEURS_VIDES
    return frozenset(str(m).strip().lower() for m in contrat.marqueurs_vides)


def est_vide(texte: pd.Series, marqueurs: frozenset = MARQUEURS_VIDES) -> pd.Series:
    """Masque des cellules qui ne portent qu'un marqueur de vide.

    `texte` est la colonne en chaînes, non détourée.

    **Une tentative d'optimisation a été essayée, puis retirée.** Ce détourage
    appelle une fonction Python par cellule — 4,5 millions d'appels sur un
    fichier de 500 000 lignes, et le poste le plus cher de l'inférence une fois
    les doublons de travail éliminés. Remplacer les trois parcours
    (`strip`, `lower`, `isin`) par une seule passe de `fullmatch` sur une
    alternation de tous les marqueurs paraissait évident.

    Mesuré : 10,6 secondes contre 9,1 — mais l'écart-type d'un passage à l'autre
    est de 0,8 seconde sur cinq répétitions, donc **l'essai n'a rien démontré,
    ni dans un sens ni dans l'autre**. On garde la version simple, faute de gain
    établi. Et on note le chiffre de dispersion, parce que sans lui on relirait
    « 10,6 contre 9,1 » comme un résultat alors que c'est du bruit.
    """
    if not marqueurs:
        return pd.Series(False, index=texte.index)
    return texte.str.strip().str.lower().isin(marqueurs)


#: Jetons booléens acceptés, en minuscules.
VRAI = frozenset({"1", "true", "vrai", "yes", "oui", "y", "o", "t"})
FAUX = frozenset({"0", "false", "faux", "no", "non", "n", "f"})

TYPES = ("integer", "number", "boolean", "datetime", "category", "string")

#: Les formes qu'une colonne de texte peut être tenue de respecter.
#:
#: Un type dit ce qu'une valeur **est** ; une forme dit à quoi elle doit
#: **ressembler**. `source_ip` est du texte pour n'importe quel type, et
#: `999.1.2.3` est du texte parfaitement valide — seule une forme le refuse.
#: C'est le contrôle qui manquait, et c'est celui qui compte sur des données
#: de sécurité : une adresse, un port, un condensat, une adresse MAC.
#:
#: Les motifs sont volontairement stricts. Un motif permissif laisse passer ce
#: qu'il prétend attraper, et une forme qui ne refuse rien est pire qu'absente
#: puisqu'elle rassure.
_OCTET = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
_V4 = rf"(?:{_OCTET}\.){{3}}{_OCTET}"
_H = r"[0-9a-fA-F]{1,4}"
#: IPv6 complet : forme longue, toutes les formes abrégées par `::`, et les
#: adresses qui finissent par une IPv4. L'ancien motif ne connaissait le `::`
#: qu'en tête ou en queue : `fe80::215:17ff:fe84:c13f`, l'adresse la plus
#: banale d'un réseau local, était déclarée invalide — donc vidée par la
#: réparation. Vérifié contre `ipaddress` dans `tests/test_zeek.py`.
_V6 = (rf"(?:(?:{_H}:){{7}}{_H}|(?:{_H}:){{1,7}}:|(?:{_H}:){{1,6}}:{_H}"
       rf"|(?:{_H}:){{1,5}}(?::{_H}){{1,2}}|(?:{_H}:){{1,4}}(?::{_H}){{1,3}}"
       rf"|(?:{_H}:){{1,3}}(?::{_H}){{1,4}}|(?:{_H}:){{1,2}}(?::{_H}){{1,5}}"
       rf"|{_H}:(?::{_H}){{1,6}}|:(?:(?::{_H}){{1,7}}|:)"
       rf"|(?:{_H}:){{6}}{_V4}|(?:{_H}:){{1,5}}:{_V4}|(?:{_H}:){{1,4}}:{_H}:{_V4}"
       rf"|(?:{_H}:){{1,3}}:(?:{_H}:){{1,2}}{_V4}|(?:{_H}:){{1,2}}:(?:{_H}:){{1,3}}{_V4}"
       rf"|{_H}::(?:{_H}:){{1,4}}{_V4}|::(?:{_H}:){{0,5}}{_V4})")

FORMES: Dict[str, str] = {
    "ipv4": rf"^{_V4}$",
    "ipv6": rf"^{_V6}$",
    "mac": r"^([0-9a-fA-F]{2}[:-]){5}[0-9a-fA-F]{2}$",
    "email": r"^[^@\s]+@[^@\s.]+\.[^@\s]{2,}$",
    "uuid": r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
    "url": r"^https?://[^\s/$.?#][^\s]*$",
    "sha256": r"^[0-9a-fA-F]{64}$",
    "md5": r"^[0-9a-fA-F]{32}$",
    # L'une ou l'autre : ce qu'un champ `addr` de journal réseau contient.
    "ip": rf"^(?:{_V4}|{_V6})$",
}

#: Une violation bloquante plafonne le score : on ne peut pas être « à 100 »
#: avec une clé non unique ou une colonne qui refuse son type. C'est ce plafond
#: qui rend impossible le 100/100 observé sur des données inutilisables.
BLOQUANTES = frozenset({
    "colonne_absente", "type_inconvertible", "cle_non_unique",
    "marqueur_vide_en_valeur", "colonne_supprimee", "cle_absente",
    "valeurs_detruites", "quantite_en_texte",
})
PLAFOND_BLOQUANT = 55

POIDS = {
    "colonne_absente": 25, "type_inconvertible": 20, "cle_non_unique": 20,
    "cle_absente": 20, "valeurs_detruites": 20, "quantite_en_texte": 20,
    "marqueur_vide_en_valeur": 15, "colonne_supprimee": 20,
    "doublons_lignes": 12, "taux_nul_depasse": 10, "imputation_excessive": 12,
    "masse_ponctuelle": 12, "lignes_perdues": 15, "hors_domaine": 8,
    "sentinelle_numerique": 12,
    "hors_plage": 8, "hors_forme": 10, "collision_de_casse": 6, "colonne_inattendue": 2,
}


# --------------------------------------------------------------------------- #
# Déclaration
# --------------------------------------------------------------------------- #
@dataclass
class ContratColonne:
    """Ce qu'une colonne doit garantir."""
    nom: str
    type: str = "string"
    nullable: bool = True
    taux_nul_max: float = 1.0
    unique: bool = False
    domaine: Optional[List[Any]] = None
    minimum: Optional[float] = None
    maximum: Optional[float] = None
    format_date: Optional[str] = None
    #: La forme que chaque valeur non vide doit respecter : un nom de `FORMES`
    #: ou une expression régulière. Une valeur qui ne la respecte pas est une
    #: **violation**, jamais une valeur corrigée en silence.
    forme: Optional[str] = None
    #: La casse porte-t-elle un sens dans cette colonne ? `True` interdit toute
    #: fusion de graphies (`OK`/`ok`). À `False`, la règle automatique
    #: s'applique quand même : voir `casse_porteuse`.
    casse_significative: bool = False
    #: Budget d'imputation propre à la colonne ; `None` -> celui du contrat.
    imputation_max: Optional[float] = None
    #: Que faire des valeurs hors de [minimum, maximum] :
    #:
    #: - `"signaler"` (défaut) — on ne touche à rien, la vérification les
    #:   compte et le journal les nomme. C'est le seul choix qui ne fabrique
    #:   rien ;
    #: - `"ecreter"` — ramener au bord le plus proche. **Cela invente des
    #:   valeurs** : trois cents revenus à 1 200 000 deviennent trois cents
    #:   revenus exactement égaux au plafond, et toute statistique calculée
    #:   ensuite porte sur une distribution qu'on a façonnée ;
    #: - `"vider"` — mettre à vide, ce qui est honnête mais déplace le problème
    #:   sur le budget d'imputation.
    #:
    #: Le défaut n'est pas de la timidité. Une valeur aberrante est tantôt une
    #: erreur de saisie, tantôt le client le plus important du fichier, et rien
    #: dans la colonne ne permet de les distinguer. Un outil qui tranche à la
    #: place de l'utilisateur se trompe en silence une fois sur deux.
    politique_aberrantes: str = "signaler"
    #: Les valeurs qui, dans CETTE colonne, veulent dire « inconnu » (`-999`,
    #: `9999`). Déclarées, elles deviennent des vides à la réparation ; jamais
    #: d'office, parce que `999` est parfois un vrai montant. La vérification les
    #: repère seule (`sentinelles_numeriques`) et les signale tant qu'elles ne
    #: sont pas déclarées.
    sentinelles: Optional[List[str]] = None

    def __post_init__(self) -> None:
        if self.type not in TYPES:
            raise ValueError(f"type inconnu : {self.type!r} (attendu : {TYPES})")
        if self.forme is not None and self.forme not in FORMES:
            # Un nom inconnu est traité comme une expression régulière, mais
            # il doit compiler : une regex fautive refuserait tout, ce qui se
            # lirait comme une colonne entièrement invalide.
            try:
                re.compile(self.forme)
            except re.error as erreur:
                raise ValueError(
                    f"forme {self.forme!r} : ni un nom connu {tuple(FORMES)} "
                    f"ni une expression régulière valide ({erreur})") from erreur
        if not self.nullable:
            self.taux_nul_max = 0.0


@dataclass
class Contrat:
    """Ce que le jeu de données entier doit garantir."""
    colonnes: List[ContratColonne] = field(default_factory=list)
    cle_primaire: List[str] = field(default_factory=list)
    sans_doublons: bool = True
    #: Part de lignes qu'on s'autorise à perdre au nettoyage, hors doublons
    #: francs (ceux-là ne sont pas une perte d'information).
    lignes_perdues_max: float = 0.05
    #: Part de cellules qu'on s'autorise à imputer dans une colonne. Au-delà,
    #: la variable n'est plus mesurée, elle est fabriquée.
    imputation_max: float = 0.20
    #: Colonnes hors contrat : tolérées (on ne connaît pas tout) mais listées.
    colonnes_inattendues_interdites: bool = False
    usage: str = ""
    #: L'usage exige-t-il une clé ? Porté par le contrat lui-même, pour que la
    #: vérification le contrôle sans consulter l'inférence (la dépendance ne va
    #: que dans un sens). Sans lui, un fichier sans aucune clé était déclaré
    #: « tenu » pour un chargement en base.
    cle_exigee: bool = False
    #: Les marqueurs de vide propres à ce contrat (voir `marqueurs_de`).
    #: `None` -> la liste générale, pour que les anciens contrats se relisent.
    marqueurs_vides: Optional[List[str]] = None
    #: Les espaces en bordure font-ils partie de la valeur ? Dans
    #: `loaded_scripts.log`, l'indentation dit la profondeur de chargement, et
    #: la rogner effaçait 506 lignes de hiérarchie sous un verdict « tenu ».
    espaces_significatifs: bool = False
    #: Les clés que le fichier **ne réfute pas**, quand aucune n'est adoptée.
    #: Ce n'est pas une clause et rien ne la vérifie : c'est une proposition.
    #: Un fichier ne prouve jamais une clé — il montre seulement que, cette
    #: fois, ces colonnes n'ont pas porté deux fois la même valeur. Choisir
    #: revient à qui sait ce que les lignes représentent.
    cles_candidates: List[List[str]] = field(default_factory=list)
    #: Une colonne de QUANTITÉS livrée en texte est-elle rédhibitoire ? Porté
    #: par le contrat (comme `cle_exigee`), fixé par l'usage. Le banc l'a montré
    #: le 04/12/2026 : devant `MAD 29` et `1 234.56`, l'inférence recule la
    #: colonne sur `string` — à raison, convertir détruirait — puis la sortie
    #: tient ce contrat reculé et l'usage « modèle » se disait « tenu 100/100 »
    #: sur des montants inutilisables. Voir `nombres_habilles`.
    quantites_typees: bool = False

    def par_nom(self) -> Dict[str, ContratColonne]:
        return {c.nom: c for c in self.colonnes}

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "Contrat":
        cols = [ContratColonne(**c) for c in d.get("colonnes", [])]
        autres = {k: v for k, v in d.items() if k != "colonnes"}
        return Contrat(colonnes=cols, **autres)


@dataclass
class Violation:
    code: str
    colonne: Optional[str]
    message: str
    #: L'ampleur mesurée (taux, compte) — ce qui rend la violation discutable
    #: plutôt qu'assénée.
    mesure: Optional[float] = None
    exemples: List[Any] = field(default_factory=list)

    @property
    def bloquante(self) -> bool:
        return self.code in BLOQUANTES


@dataclass
class Rapport:
    violations: List[Violation] = field(default_factory=list)
    satisfait: List[str] = field(default_factory=list)
    score: int = 0
    lignes: int = 0
    colonnes: int = 0

    @property
    def tient(self) -> bool:
        return not self.violations

    @property
    def bloquantes(self) -> List[Violation]:
        return [v for v in self.violations if v.bloquante]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tient": self.tient,
            "score": self.score,
            "lignes": self.lignes,
            "colonnes": self.colonnes,
            "violations": [
                {**asdict(v), "bloquante": v.bloquante} for v in self.violations
            ],
            "satisfait": self.satisfait,
        }


# --------------------------------------------------------------------------- #
# Conversions : « cette colonne tient-elle son type ? »
# --------------------------------------------------------------------------- #
def _texte(s: pd.Series) -> pd.Series:
    return s.dropna().astype(str).str.strip()


#: Ce qu'on retire avant de lire un nombre : espaces de toute sorte, espace
#: insécable, séparateur de milliers fin, signe pourcent.
_BRUIT_NUMERIQUE = r"[\s  %]"


def _numerique(s: pd.Series) -> pd.Series:
    """Conversion numérique tolérante au format européen (virgule, espace fin).

    Deux optimisations, mesurées plutôt que supposées. Le profil d'un fichier de
    500 000 lignes montrait **6,5 secondes sur 14,5** passées ici, en quatre
    `str.replace` enchaînés — soit quatre parcours Python de la colonne entière,
    et près de huit millions d'appels de lambda.

    1. **Chemin rapide.** La plupart des colonnes numériques sont déjà écrites
       proprement : `to_numeric` les lit sans qu'on touche au texte. On n'entre
       dans la normalisation que si la lecture directe échoue quelque part.
    2. **Un seul passage de nettoyage** par expression régulière au lieu de
       quatre remplacements littéraux.
    """
    # Les booléens EN PREMIER, et convertis. `is_numeric_dtype` répond `True`
    # pour `bool`, si bien qu'une colonne booléenne ressortait telle quelle et
    # faisait lever tout ce qui soustrait ensuite — un quantile, un écart
    # interquartile, un écrêtage. C'est la troisième fois que ce piège se
    # referme dans ce projet : il avait déjà fait planter le profileur sur un
    # fichier de 17 colonnes dont 8 booléennes, puis l'inférence de plage.
    # On le coupe ici, à la racine, plutôt qu'au cas par cas chez les appelants.
    if pd.api.types.is_bool_dtype(s):
        return s.dropna().astype("float64")
    if pd.api.types.is_numeric_dtype(s):
        return s.dropna()
    nn = s.dropna()
    if nn.empty:
        return pd.to_numeric(nn, errors="coerce")

    direct = pd.to_numeric(nn, errors="coerce")
    if bool(direct.notna().all()):
        return _au_chiffre_pres(direct, nn)

    brut = (nn.astype(str)
              .str.replace(_BRUIT_NUMERIQUE, "", regex=True)
              .str.replace(",", ".", regex=False))
    return _au_chiffre_pres(pd.to_numeric(brut, errors="coerce"), brut)


def _au_chiffre_pres(lu: pd.Series, texte: pd.Series) -> pd.Series:
    """Relit avec `float()` les nombres que la lecture rapide peut arrondir.

    `pd.to_numeric` n'est pas exact au dernier chiffre : `-2.1504318496896954e+09`
    (un horodatage d'un `ntp.log` réel) ressortait `-2150431849.689696`. L'écart
    est d'un dixième de microseconde, mais le fichier livré n'était plus le
    fichier reçu, et aucun contrôle ne le voyait. La lecture rapide est exacte
    tant que le nombre tient en quinze chiffres sans exposant ; au-delà, on
    relit la cellule avec `float()`, qui arrondit correctement. Les entiers
    restent des entiers : rien à relire.
    """
    if not pd.api.types.is_float_dtype(lu):
        return lu
    t = texte.astype(str)
    douteux = lu.notna() & ((t.str.len() > 15) | t.str.contains("e", case=False, regex=False))
    if not bool(douteux.any()):
        return lu

    def exact(v: str) -> float:
        try:
            return float(v)
        except ValueError:
            return float("nan")

    relu = t[douteux].map(exact)
    relu = relu[relu.notna()]
    lu = lu.copy()
    lu.loc[relu.index] = relu
    return lu


def casse_ordinaire(v: str) -> bool:
    """`rabat`, `RABAT`, `Rabat`, `Ain Diab` : les graphies qu'on obtient en
    écrivant un mot. `ShADTdtr` ou `iPhone` n'en sont pas."""
    return v in (v.lower(), v.upper(), v.capitalize(), v.title())


def casse_porteuse(valeurs) -> bool:
    """La casse porte-t-elle un sens dans cette colonne ?

    Oui dès qu'un groupe de graphies qui ne diffèrent que par la casse contient
    une forme à casse mixte. Le champ `history` de Zeek en est le cas d'école :
    `ShADTdtr` et `ShADTdtR` ne sont pas deux écritures d'un même mot, la
    majuscule dit que le paquet vient de l'initiateur. Les fusionner comme
    `Rabat` et `rabat` détruisait 17 valeurs sur 119 d'un journal réel.

    La décision vaut pour **toute la colonne** : dans une colonne de codes,
    `Sr` et `SR` sont deux graphies ordinaires et pourtant deux codes
    distincts. Dans le doute on ne fusionne rien — un refus se corrige, une
    fusion ne se défait pas.
    """
    groupes: Dict[str, List[str]] = {}
    for v in valeurs:
        t = str(v).strip()
        groupes.setdefault(t.lower(), []).append(t)
    return any(len(set(g)) > 1 and not all(casse_ordinaire(x) for x in set(g))
               for g in groupes.values())


_DATE_CHIFFREE = r"^\s*(\d{1,2})[/.\-](\d{1,2})[/.\-](\d{2}|\d{4})(?!\d)"


def lire_dates(s: pd.Series, format_date: Optional[str] = None) -> pd.Series:
    """Convertit en dates **sans rien inventer** ; ce qui ne tient pas devient NaT.

    Laissé à lui-même, l'analyseur de dates complète ce qui manque et tranche ce
    qui est ambigu, sans le dire. Trois cas trouvés sur des journaux réels :

    - **une heure seule** (`06:55:46`) recevait la date du jour de l'exécution ;
    - **un jour sans année** n'a pas d'année à recevoir ;
    - **`01/03/2024`** : 1er mars ou 3 janvier ? L'analyseur choisit le mois
      d'abord, et lit donc de travers tout fichier français ou marocain dont
      les jours tiennent sous 13 — puis rejette `15/03/2024`.

    Donc : une valeur n'est une date que si elle **porte** une date (une année
    sur quatre chiffres, ou trois nombres séparés). Et l'ordre jour/mois se lit
    **dans la colonne** : un premier nombre au-dessus de 12 dit « jour
    d'abord », un second « mois d'abord ». Si aucun ne tranche, la colonne est
    ambiguë et on ne convertit pas — `format_date` dans le contrat lève le doute.
    """
    if pd.api.types.is_datetime64_any_dtype(s):
        return s
    if format_date:
        return pd.to_datetime(s, errors="coerce", format=format_date)
    texte = s.where(s.isna(), s.astype(str))
    plein = texte.fillna("")
    chiffree = plein.str.extract(_DATE_CHIFFREE)
    est_chiffree = chiffree[0].notna()
    porte = plein.str.contains(r"\d{4}") | est_chiffree

    jour_dabord = False
    if est_chiffree.any():
        a = chiffree[0][est_chiffree].astype(int)
        b = chiffree[1][est_chiffree].astype(int)
        j, m = bool((a > 12).any()), bool((b > 12).any())
        if j == m and not bool((a == b).all()):
            # contradictoire (les deux) ou indécidable (aucun) : on s'abstient
            porte = porte & ~est_chiffree
        jour_dabord = j
    # Chaque format est lu À PART. Laissé à lui-même, `to_datetime` déduit le
    # format de la première valeur et met à vide celles qui n'y correspondent
    # pas : une colonne à 95 % ISO et 5 % `jj/mm/aaaa` perdait ses 5 %, et
    # finissait déclarée texte (trouvé par le banc de mesure, 16/11/2026).
    import warnings
    # Masques en tableaux numpy simples : sous pandas 3, `str.match` rend un
    # booléen « nullable » qui n'est plus accepté comme clé d'affectation
    # (InvalidIndexError — vu en reproduisant la CI, 16/11/2026).
    def _b(x) -> np.ndarray:
        return np.asarray(pd.Series(x, index=s.index).fillna(False), dtype=bool)

    iso = _b(plein.str.match(r"^\s*\d{4}-\d{1,2}-\d{1,2}"))
    p_ = _b(porte)
    chiffree_lisible = _b(est_chiffree) & p_ & ~iso
    reste = p_ & ~iso & ~chiffree_lisible
    # Un tableau numpy, emballé à la fin : sous pandas 3, une série créée
    # depuis une valeur unique est en lecture seule.
    out = np.full(len(s), np.datetime64("NaT", "ns"), dtype="datetime64[ns]")

    def _ns(x) -> np.ndarray:
        """En nanosecondes ; hors de cette plage -> vide. pandas 2 le faisait
        seul ; pandas 3 lit aussi l'an 1200, et la conversion débordait."""
        x = pd.Series(x)
        try:
            return x.to_numpy(dtype="datetime64[ns]")
        except (OverflowError, ValueError):
            x = x.where((x >= pd.Timestamp.min) & (x <= pd.Timestamp.max))
            return x.astype("datetime64[ns]").to_numpy()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if iso.any():
            out[iso] = _ns(pd.to_datetime(texte[iso].astype(str).str.strip(), errors="coerce",
                                           format="ISO8601"))
        if chiffree_lisible.any():
            a = chiffree[0][chiffree_lisible].astype(int).to_numpy()
            b = chiffree[1][chiffree_lisible].astype(int).to_numpy()
            an = chiffree[2][chiffree_lisible].astype(str)
            longue = (an.str.len() == 4).to_numpy()
            jour, mois = (a, b) if jour_dabord else (b, a)
            composees = pd.to_datetime(
                pd.DataFrame({"year": np.where(longue, an.to_numpy(), "0").astype(int),
                              "month": mois, "day": jour}),
                errors="coerce")
            out[chiffree_lisible] = _ns(composees.where(longue))
            # Une année sur deux chiffres : on laisse l'analyseur trancher, comme avant.
            courte = chiffree_lisible.copy()
            courte[chiffree_lisible] = ~longue
            if courte.any():
                out[courte] = _ns(pd.to_datetime(texte[courte], errors="coerce",
                                             dayfirst=jour_dabord))
        if reste.any():
            out[reste] = _ns(pd.to_datetime(texte[reste], errors="coerce",
                                        dayfirst=jour_dabord))
    conv = pd.Series(out, index=s.index)
    return conv.where(porte)


#: Un nombre « habillé » : une unité ou une devise collée, et/ou des milliers
#: groupés par une espace, une espace insécable ou une virgule. Le cœur doit
#: être un nombre à point décimal ; `15044B` ou `A12` n'en sont jamais.
_UNITE = r"(?:€|\$|£|%|MAD|DH|DHS|EUR|USD|GBP|kg|g|km|m)"
#: Deux conventions : décimale point (milliers : espace, insécable, virgule) et
#: décimale virgule (milliers : espace, insécable, point) — `1.200,5`, `1 200,5`.
#: Sans la seconde, une seule cellule à la française faisait dire « pas une
#: colonne de nombres » (banc, issue #1, 04/12/2026).
_COEUR = (r"[+-]?(?:(?:\d{1,3}(?:[ \u00a0\u202f,]\d{3})+|\d+)(?:\.\d+)?"
          r"|(?:\d{1,3}(?:[ \u00a0\u202f.]\d{3})+|\d+)(?:,\d+)?)")
_HABILLE = re.compile(rf"^(?:{_UNITE}\s?)?{_COEUR}(?:\s?{_UNITE})?$", re.IGNORECASE)
_NU = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")


def nombres_habilles(valeurs) -> Tuple[int, List[str]]:
    """Combien de valeurs sont des nombres habillés, dans une colonne qui ne
    contient QUE des nombres (nus ou habillés). 0 sinon.

    La condition « que des nombres » est ce qui sépare `MAD 29` de `15044B` :
    une colonne de références (Online Retail, `StockCode`) contient des valeurs
    qui ne sont pas des nombres du tout, et reculer sur `string` y est juste.
    Ici, chaque valeur EST une quantité ; seule l'écriture empêche de la lire.
    On ne convertit rien : décider qu'une virgule groupe des milliers est une
    convention, comme `(1200)` en comptabilité. On mesure, on bloque, on nomme.
    """
    habilles: List[str] = []
    vus = 0
    for v in valeurs:
        if v is None or (isinstance(v, float) and math.isnan(v)):
            continue
        t = str(v).strip()
        if not t:
            continue
        vus += 1
        if _NU.match(t):
            continue
        if not _HABILLE.match(t):
            return 0, []
        habilles.append(t)
    if not habilles or len(habilles) == vus:
        # Aucune, ou rien que des habillées sans un seul nombre nu : sans nombre
        # nu, rien ne prouve que la colonne est une quantité (« 12 kg » seul
        # peut être un libellé de produit).
        return 0, []
    return len(habilles), sorted(set(habilles))[:3]


_TOUT_EN_9 = re.compile(r"^-?9{2,}(?:\.0+)?$")


def est_sentinelle_declaree(texte: pd.Series, cc: Optional["ContratColonne"]) -> pd.Series:
    """Masque des cellules égales (en nombre) à une sentinelle déclarée."""
    if cc is None or not cc.sentinelles:
        return pd.Series(False, index=texte.index)
    cibles = set()
    for v in cc.sentinelles:
        try:
            cibles.add(float(v))
        except (TypeError, ValueError):
            pass
    nombres = pd.to_numeric(texte.astype(str).str.strip(), errors="coerce")
    return texte.notna() & nombres.isin(cibles)


def sentinelles_numeriques(s: pd.Series) -> Tuple[int, List[str]]:
    """Combien de cellules portent une valeur « tout en 9 » qui veut dire inconnu.

    Quatre conditions, toutes nécessaires : la valeur est faite de 9 (`99`, `-999`,
    `9999`) ; elle est **répétée** (un 999 unique est plus probablement une
    mesure) ; elle sort de l'intervalle interquartile ×3 des **autres** valeurs
    (un âge de 99 ans reste dans la plage des âges) ; et elle en est **isolée** :
    plus de 3 écarts interquartiles la séparent de la valeur réelle la plus proche
    (sinon c'est un plafond de saisie, pas un inconnu). Le banc (série dure,
    04/12/2026) avait `-999` et `9999` dans `age` : la passe les gardait comme
    des âges, signalés au mieux comme « valeurs extrêmes », et toute moyenne
    calculée ensuite était fausse.

    Mesurée sur le texte des cellules, donc aussi dans une colonne restée en
    texte (`age` du Titanic, à cause d'un `MAD 14`).
    """
    if pd.api.types.is_bool_dtype(s):
        return 0, []
    texte = s.dropna().astype(str).str.strip()
    if texte.empty:
        return 0, []
    neuf = texte.str.match(_TOUT_EN_9).fillna(False).astype(bool)
    if not bool(neuf.any()):
        return 0, []
    nombres = pd.to_numeric(texte, errors="coerce")
    autres = nombres[~neuf & nombres.notna()]
    if len(autres) < 10:
        return 0, []
    q1, q3 = float(autres.quantile(.25)), float(autres.quantile(.75))
    iqr = q3 - q1
    if iqr <= 0:
        return 0, []
    bas, haut = q1 - 3 * iqr, q3 + 3 * iqr
    total, vues = 0, []
    for valeur, n in nombres[neuf].value_counts().items():
        # ISOLÉE, pas seulement hors plage : `hours_per_week = 99` de UCI Adult
        # (85 lignes) est un plafond de saisie — « 99 heures ou plus » — et 98, 97
        # existent juste en dessous. Un code d'inconnu, lui, est loin de toute
        # vraie valeur (`9999` face à des âges qui s'arrêtent à 80).
        ecart = float((autres - valeur).abs().min())
        if n >= 2 and (valeur < bas or valeur > haut) and ecart > 3 * iqr:
            total += int(n)
            vues.append(sorted(set(texte[neuf & (nombres == valeur)]))[0])
    return total, sorted(vues)[:3]


def part_convertible(s: pd.Series, type_: str,
                     format_date: Optional[str] = None) -> Tuple[float, List[Any]]:
    """Part des valeurs non nulles qui tiennent le type, et jusqu'à 3 exemples
    de celles qui ne le tiennent pas.

    On mesure sur les non-nuls : la nullité est un contrôle séparé, et les
    confondre produit un diagnostic qui dit « mauvais type » là où le vrai
    défaut est « trop de vides ».
    """
    nn = s.dropna()
    if nn.empty or type_ in ("string", "category"):
        return 1.0, []

    if type_ in ("integer", "number"):
        conv = _numerique(nn)
        ok = conv.notna()
        if type_ == "integer":
            ok = ok & (np.mod(conv.fillna(0.5), 1) == 0)
    elif type_ == "boolean":
        if pd.api.types.is_bool_dtype(nn):
            ok = pd.Series(True, index=nn.index)
        else:
            ok = _texte(nn).str.lower().isin(VRAI | FAUX)
    elif type_ == "datetime":
        if pd.api.types.is_datetime64_any_dtype(nn):
            ok = pd.Series(True, index=nn.index)
        else:
            ok = lire_dates(_texte(nn), format_date).notna()
    else:  # pragma: no cover - `type` est validé à la construction
        return 1.0, []

    ok = ok.reindex(nn.index, fill_value=False)
    mauvais = nn[~ok]
    return float(ok.mean()), [str(v) for v in mauvais.head(3)]


def convertir(s: pd.Series, type_: str,
              format_date: Optional[str] = None) -> pd.Series:
    """Applique le type déclaré, en laissant NaN ce qui ne tient pas.

    Sert à produire la sortie typée : le typage est le livrable, pas un effet
    de bord. Les valeurs non convertibles deviennent nulles — et c'est alors le
    contrôle de nullité qui les signale, pas un silence.
    """
    if type_ == "number":
        return pd.to_numeric(_numerique(s).reindex(s.index), errors="coerce")
    if type_ == "integer":
        lu = _numerique(s)
        if lu.dtype.kind == "i":
            # `Int64` AVANT de reloger les vides : réindexer une colonne
            # d'entiers la fait passer par un flottant, qui arrondit au-delà
            # de 2^53 — un grand compteur à côté d'un vide changeait de valeur.
            return lu.astype("Int64").reindex(s.index)
        return (pd.to_numeric(lu.reindex(s.index), errors="coerce")
                .astype("Int64"))
    if type_ == "boolean":
        bas = s.where(s.notna()).astype("object").map(
            lambda v: str(v).strip().lower() if v is not None and v == v else None)
        return bas.map(
            lambda v: True if v in VRAI else (False if v in FAUX else pd.NA)
        ).astype("boolean")
    if type_ == "datetime":
        return lire_dates(s, format_date)
    if type_ == "category":
        return s.astype("object").astype("category")
    return s.astype("object")


# --------------------------------------------------------------------------- #
# Vérification
# --------------------------------------------------------------------------- #
def _est_marqueur_vide(v: Any) -> bool:
    """Un marqueur de vide isolé. Gardé pour les tests et les cas unitaires ;
    les parcours de colonne passent par `_marqueurs`, qui est vectorisé."""
    return isinstance(v, str) and v.strip().lower() in MARQUEURS_VIDES


def _texte_normalise(s: pd.Series) -> Optional[pd.Series]:
    """La colonne en texte détouré et minuscule, ou `None` si c'est inutile.

    Calculée **une seule fois par colonne** et repassée aux contrôles qui en ont
    besoin. Chaque contrôle la recalculait pour son compte : sur un fichier de
    500 000 lignes, la vérification y passait deux secondes à refaire trois fois
    la même chose.

    `None` pour une colonne numérique ou temporelle : aucune de ses valeurs ne
    peut être un marqueur textuel ni entrer en collision de casse, et la
    convertir en texte pour s'en assurer coûte plus cher que tout le reste.
    """
    if (pd.api.types.is_numeric_dtype(s) or pd.api.types.is_bool_dtype(s)
            or pd.api.types.is_datetime64_any_dtype(s)):
        return None
    return s.dropna().astype(str).str.strip()



def _marqueurs(texte: Optional[pd.Series],
               marqueurs: frozenset = MARQUEURS_VIDES) -> Optional[pd.Series]:
    """Masque booléen des cellules qui portent un marqueur de vide.

    `isin` sur une série plutôt que `map` d'une fonction Python : le second
    faisait un appel par cellule, soit un demi-million d'appels sur une seule
    colonne d'un fichier de taille ordinaire.
    """
    if texte is None or texte.empty or not marqueurs:
        return None
    return est_vide(texte, marqueurs)


def verify(df: pd.DataFrame, contrat: Contrat,
           origine: Optional[pd.DataFrame] = None) -> Rapport:
    """Vérifie le contrat contre `df`, et contre `origine` pour la perte
    d'information.

    Aucun contrôle ici ne consulte le profileur : chacun est une mesure sur le
    DataFrame. C'est la condition pour que le rapport puisse contredire le
    nettoyeur — et donc pour qu'il serve à quelque chose.
    """
    r = Rapport(lignes=len(df), colonnes=len(df.columns))
    n = max(1, len(df))
    attendues = contrat.par_nom()
    marqueurs = marqueurs_de(contrat)

    for nom, cc in attendues.items():
        if nom not in df.columns:
            r.violations.append(Violation(
                "colonne_absente", nom,
                f"la colonne « {nom} » est absente du résultat"))
            continue

        s = df[nom]
        # Une seule conversion en texte pour toute la colonne, partagée par les
        # contrôles de marqueurs, de domaine et de casse.
        texte_nn = _texte_normalise(s)

        # 1. Le type tient-il ?
        part, exemples = part_convertible(s, cc.type, cc.format_date)
        if part < 1.0:
            r.violations.append(Violation(
                "type_inconvertible", nom,
                f"« {nom} » : {(1 - part) * 100:.1f}% des valeurs non nulles ne "
                f"tiennent pas le type {cc.type}",
                mesure=round(1 - part, 4), exemples=exemples))
        else:
            r.satisfait.append(f"« {nom} » tient entièrement le type {cc.type}")

        # 1 ter. Des « tout en 9 » qui veulent dire inconnu, comptés comme mesures.
        combien, formes = sentinelles_numeriques(s.mask(est_sentinelle_declaree(s, cc)))
        if combien:
            r.violations.append(Violation(
                "sentinelle_numerique", nom,
                f"« {nom} » : {combien} cellule(s) valent "
                f"{' / '.join(formes)} — un nombre fait de 9, répété, hors de "
                f"l'intervalle des autres valeurs : la marque habituelle d'un "
                f"inconnu. Compté comme une mesure, il fausse toute moyenne. Rien "
                f"n'est vidé d'office : déclarez-les dans « sentinelles » pour qu'ils "
                f"deviennent des vides, ou confirmez que ce sont des valeurs",
                mesure=round(combien / n, 4), exemples=formes))

        # 1 bis. Une quantité livrée en texte (usages qui l'interdisent).
        if contrat.quantites_typees and cc.type in ("string", "category"):
            combien, formes = nombres_habilles(s)
            if combien:
                r.violations.append(Violation(
                    "quantite_en_texte", nom,
                    f"« {nom} » : toutes les valeurs sont des nombres, mais "
                    f"{combien} sont écrits avec une unité ou un séparateur de "
                    f"milliers ({', '.join(repr(x) for x in formes)}) : la "
                    f"colonne est livrée en texte et aucun calcul ne la lira. "
                    f"Rien n'est converti d'office (une virgule qui groupe des "
                    f"milliers est une convention) : confirmez-la et "
                    f"convertissez, ou déclarez que cette colonne n'est pas une "
                    f"quantité",
                    mesure=round(combien / n, 4), exemples=formes))

        # 2. Un marqueur de vide assis dans une cellule non nulle. C'est le
        #    défaut qui passe tous les contrôles de complétude : la cellule est
        #    « remplie », mais avec un mot qui veut dire vide.
        masque = _marqueurs(texte_nn, marqueurs)
        if masque is not None and bool(masque.any()):
            taux = float(masque.sum()) / n
            r.violations.append(Violation(
                "marqueur_vide_en_valeur", nom,
                f"« {nom} » : {int(masque.sum())} cellules ({taux * 100:.1f}%) "
                f"contiennent un marqueur de vide traité comme une valeur",
                mesure=round(taux, 4),
                exemples=sorted(set(texte_nn[masque].head(50)))[:3]))

        # 3. Nullité
        taux_nul = float(s.isna().sum()) / n
        if taux_nul > cc.taux_nul_max + 1e-9:
            r.violations.append(Violation(
                "taux_nul_depasse", nom,
                f"« {nom} » : {taux_nul * 100:.1f}% de valeurs nulles, "
                f"plafond déclaré {cc.taux_nul_max * 100:.1f}%",
                mesure=round(taux_nul, 4)))
        elif cc.taux_nul_max == 0.0:
            r.satisfait.append(f"« {nom} » n'a aucune valeur nulle")

        # 4. Unicité de colonne
        if cc.unique:
            nn2 = s.dropna()
            doublons = int(len(nn2) - nn2.nunique())
            if doublons:
                r.violations.append(Violation(
                    "cle_non_unique", nom,
                    f"« {nom} » est déclarée unique mais porte "
                    f"{doublons} doublon(s)",
                    mesure=float(doublons),
                    exemples=[str(v) for v in
                              nn2[nn2.duplicated()].drop_duplicates().head(3)]))
            else:
                r.satisfait.append(f"« {nom} » est unique")

        # 5. Domaine
        if cc.domaine is not None:
            permis = {str(v) for v in cc.domaine}
            vus = texte_nn if texte_nn is not None else _texte(s)
            dehors = vus[~vus.isin(permis)]
            if len(dehors):
                r.violations.append(Violation(
                    "hors_domaine", nom,
                    f"« {nom} » : {len(dehors)} valeur(s) hors du domaine déclaré",
                    mesure=float(len(dehors)),
                    exemples=sorted(set(dehors.astype(str)))[:3]))
            else:
                r.satisfait.append(f"« {nom} » reste dans son domaine déclaré")

        # 5 bis. Forme — à quoi la valeur doit ressembler.
        #
        # Séparé du domaine exprès : un domaine énumère les valeurs permises,
        # une forme décrit celles qu'on ne peut pas énumérer. On ne liste pas
        # les adresses IP valides.
        if cc.forme is not None:
            motif = re.compile(FORMES.get(cc.forme, cc.forme))
            vus = texte_nn if texte_nn is not None else _texte(s).dropna()
            mauvaises = vus[~vus.astype(str).str.match(motif)]
            if len(mauvaises):
                r.violations.append(Violation(
                    "hors_forme", nom,
                    f"« {nom} » : {len(mauvaises)} valeur(s) ne respectent pas "
                    f"la forme « {cc.forme} »",
                    mesure=float(len(mauvaises)),
                    exemples=sorted(set(mauvaises.astype(str)))[:3]))
            else:
                r.satisfait.append(f"« {nom} » respecte la forme « {cc.forme} »")

        # 6. Plage
        if cc.minimum is not None or cc.maximum is not None:
            v = _numerique(s).dropna()
            bas = int((v < cc.minimum).sum()) if cc.minimum is not None else 0
            haut = int((v > cc.maximum).sum()) if cc.maximum is not None else 0
            if bas or haut:
                # Une borne absente ne s'écrit pas « None » : on ne cite que
                # celles qui existent.
                detail = [f"{bas} valeur(s) sous {cc.minimum:g}"] if bas else []
                if haut:
                    detail.append(f"{haut} valeur(s) au-dessus de {cc.maximum:g}")
                r.violations.append(Violation(
                    "hors_plage", nom, f"« {nom} » : {', '.join(detail)}",
                    mesure=float(bas + haut)))
            elif cc.maximum is None:
                r.satisfait.append(f"« {nom} » ne descend jamais sous {cc.minimum:g}")
            elif cc.minimum is None:
                r.satisfait.append(f"« {nom} » ne dépasse jamais {cc.maximum:g}")
            else:
                r.satisfait.append(
                    f"« {nom} » reste dans [{cc.minimum:g}, {cc.maximum:g}]")

        # 7. Collision de casse — deux modalités qui ne diffèrent que par la
        #    casse ou les espaces sont une seule modalité comptée deux fois.
        #    Aucun contrôle du profileur ne le voit, et c'est ce qui laissait
        #    passer `Rabat` / `rabat`.
        if cc.type in ("string", "category") and not cc.domaine                 and texte_nn is not None:
            vals = texte_nn.unique()
            if (1 < len(vals) <= 10000 and not cc.casse_significative
                    and not casse_porteuse(vals)):
                groupes: Dict[str, set] = {}
                for v in vals:
                    groupes.setdefault(v.lower(), set()).add(v)
                collisions = [sorted(g) for g in groupes.values() if len(g) > 1]
                if collisions:
                    r.violations.append(Violation(
                        "collision_de_casse", nom,
                        f"« {nom} » : {len(collisions)} modalité(s) dédoublée(s) "
                        f"par la casse ou les espaces",
                        mesure=float(len(collisions)),
                        exemples=[" / ".join(g) for g in collisions[:3]]))

    if contrat.colonnes_inattendues_interdites:
        for nom in df.columns:
            if nom not in attendues:
                r.violations.append(Violation(
                    "colonne_inattendue", nom, f"« {nom} » n'est pas au contrat"))

    # 8. Clé primaire, éventuellement composite
    if contrat.cle_exigee and not contrat.cle_primaire:
        piste = ""
        if contrat.cles_candidates:
            premiere = contrat.cles_candidates[0]
            piste = (f". Ce fichier ne réfute pas « {' + '.join(premiere)} » "
                     f"(--cle {'+'.join(premiere)}) : à déclarer si ces colonnes "
                     f"identifient vraiment une ligne")
        r.violations.append(Violation(
            "cle_absente", None,
            "l'usage exige une clé, et aucune n'est déclarée : un chargement "
            "incrémental ou une jointure dupliquerait des lignes sans le "
            "signaler — désignez une clé, éventuellement composite" + piste))
    if contrat.cle_primaire:
        manquantes = [c for c in contrat.cle_primaire if c not in df.columns]
        if manquantes:
            r.violations.append(Violation(
                "colonne_absente", ", ".join(manquantes),
                f"la clé primaire exige {manquantes}, absente(s) du résultat"))
        else:
            cle = df[contrat.cle_primaire]
            doublons = int(cle.duplicated().sum())
            nuls = int(cle.isna().any(axis=1).sum())
            if doublons or nuls:
                detail = []
                if doublons:
                    detail.append(f"{doublons} ligne(s) en doublon de clé")
                if nuls:
                    detail.append(f"{nuls} ligne(s) à clé nulle")
                r.violations.append(Violation(
                    "cle_non_unique", "+".join(contrat.cle_primaire),
                    "clé primaire non valide : " + ", ".join(detail),
                    mesure=float(doublons + nuls)))
            else:
                r.satisfait.append(
                    f"la clé {'+'.join(contrat.cle_primaire)} identifie chaque ligne")

    # 9. Doublons de lignes entières
    if contrat.sans_doublons and len(df):
        d = int(df.duplicated().sum())
        if d:
            r.violations.append(Violation(
                "doublons_lignes", None,
                f"{d} ligne(s) entièrement dupliquée(s)", mesure=float(d)))
        else:
            r.satisfait.append("aucune ligne entièrement dupliquée")

    if origine is not None:
        _perte_information(df, origine, contrat, r)

    r.score = noter(r)
    return r


def _base_equivalente(origine: pd.DataFrame,
                      contrat: Optional[Contrat] = None) -> pd.DataFrame:
    """L'entrée, un exemplaire par ligne au sens du vérificateur.

    Deux lignes sont équivalentes si elles ne diffèrent que par des espaces en
    bordure, la casse, ou la façon d'écrire « vide » (marqueur ou cellule
    vide). Les marqueurs deviennent de vrais vides dans la base rendue, pour
    que les taux de vides comparés avant/après mesurent la même chose.

    La clé de comparaison est en minuscules, mais la base garde les valeurs
    d'origine : seule l'identité des lignes change, pas leur contenu.

    Cette équivalence suit ce que le contrat déclare : là où les espaces ou la
    casse portent un sens, deux lignes qui ne diffèrent que par eux sont deux
    lignes, et seuls les marqueurs du contrat valent vide. Sans cela, le
    vérificateur compterait comme « déjà vides en entrée » des valeurs que la
    réparation n'a plus le droit de vider, et ne verrait pas leur destruction.
    """
    marqueurs = marqueurs_de(contrat)
    garde_espaces = bool(contrat and contrat.espaces_significatifs)
    casse = ({c.nom for c in contrat.colonnes if c.casse_significative}
             if contrat else set())
    vue = origine.copy()
    cle = pd.DataFrame(index=origine.index)
    for nom in origine.columns:
        s = origine[nom]
        if (pd.api.types.is_numeric_dtype(s) or pd.api.types.is_bool_dtype(s)
                or pd.api.types.is_datetime64_any_dtype(s)):
            cle[nom] = s
            continue
        texte = s.where(s.isna(), s.astype(str))
        vide = texte.notna() & est_vide(texte.fillna(""), marqueurs)
        if contrat is not None:
            vide = vide | est_sentinelle_declaree(texte, contrat.par_nom().get(nom))
        vue[nom] = s.mask(vide)
        k = texte if garde_espaces else texte.str.strip()
        cle[nom] = (k if nom in casse else k.str.lower()).mask(vide)
    garder = ~cle.duplicated()
    return vue[garder].reset_index(drop=True)


def _perte_information(df: pd.DataFrame, origine: pd.DataFrame,
                       contrat: Contrat, r: Rapport) -> None:
    """Ce que le nettoyage a coûté — le contrôle que l'ancien score n'avait pas.

    Trois mesures, toutes des comparaisons avant/après :

    - **lignes perdues**, hors doublons francs (les retirer n'est pas une perte) ;
    - **taux de remplissage** par colonne : une colonne dont on a comblé un
      tiers des vides n'est plus mesurée, elle est en partie fabriquée ;
    - **masse ponctuelle** : le remplissage s'est-il concentré sur **une seule**
      valeur ? Combler 33% d'une variable en répartissant sur sa distribution et
      la combler en écrasant tout sur la médiane sont deux gestes différents, et
      seul le second détruit la variance.

    Deux pièges, trouvés en contre-épreuve sur une sortie correcte que ces
    contrôles accusaient à tort :

    - **comparer des comptes entre deux tailles.** Dédupliquer retire des lignes,
      dont certaines portaient des vides : le compte de nuls baisse sans qu'on
      ait imputé quoi que ce soit. On compare donc des **taux**.
    - **prendre une normalisation pour une imputation.** Ramener `"  Casablanca "`
      à `"Casablanca"` concentre 105 lignes sur une étiquette — c'est le résultat
      voulu, pas une masse ponctuelle. Une imputation se reconnaît à la **chute
      du taux de nuls** ; un renommage le laisse intact. Le contrôle de masse ne
      s'arme donc que là où des vides ont effectivement été comblés.
    """
    n_av, n_ap = len(origine), len(df)
    # Troisième piège, trouvé le 15/11/2026 : compter les doublons sur le
    # fichier BRUT. « rabat » et « Rabat », « N/A » et une cellule vide font
    # deux lignes différentes à l'octet près et une seule une fois réparées ;
    # la réparation les fusionne à bon droit, et le contrôle comptait ces
    # retraits comme des pertes, puis la baisse du taux de vides qui en
    # résulte comme des imputations. On compare donc à la base que le
    # vérificateur construit LUI-MÊME selon sa propre équivalence de lignes
    # (espaces, casse, marqueurs de vide) — sans rien demander au nettoyeur.
    base = _base_equivalente(origine, contrat)
    francs = n_av - len(base)
    perdues = max(0, n_av - francs - n_ap)
    if n_av and perdues / n_av > contrat.lignes_perdues_max + 1e-9:
        r.violations.append(Violation(
            "lignes_perdues", None,
            f"{perdues} ligne(s) perdues hors doublons "
            f"({perdues / n_av * 100:.1f}%), budget "
            f"{contrat.lignes_perdues_max * 100:.1f}%",
            mesure=round(perdues / n_av, 4)))

    par_nom = contrat.par_nom()
    for nom in origine.columns:
        if nom not in df.columns:
            r.violations.append(Violation(
                "colonne_supprimee", nom,
                f"« {nom} » existait en entrée et a disparu du résultat"))
            continue
        if not n_ap:
            continue

        cc = par_nom.get(nom)
        budget = (cc.imputation_max if cc and cc.imputation_max is not None
                  else contrat.imputation_max)

        # Des valeurs présentes en entrée, vides en sortie. La réparation met à
        # vide ce qui ne tient pas le type ou la forme déclarés, et le dit dans
        # son journal — mais le vérificateur ne lit pas le journal, et tant
        # que le taux de vides restait sous son plafond, le contrat était
        # déclaré tenu sur une sortie amputée (un `beaucoup` dans un compteur
        # d'octets disparaissait sans violation). Ici on compte : les retraits
        # de lignes et les imputations ne peuvent que FAIRE BAISSER le nombre
        # de vides, donc une hausse est une destruction certaine. C'est une
        # borne basse, sans faux positif.
        detruites = int(df[nom].isna().sum()) - int(base[nom].isna().sum())
        if detruites > 0 and not (cc and cc.politique_aberrantes == "vider"):
            r.violations.append(Violation(
                "valeurs_detruites", nom,
                f"« {nom} » : au moins {detruites} valeur(s) présente(s) en entrée "
                f"sont vides en sortie — illisibles dans le type ou la forme "
                f"déclarés. Le fichier livré n'est plus le fichier reçu : à "
                f"corriger à la source, ou à déclarer autrement",
                mesure=float(detruites)))

        # Taux et non comptes : voir le premier piège du docstring.
        comble = max(0.0, float(base[nom].isna().mean())
                     - float(df[nom].isna().mean()))
        if comble > budget + 1e-9:
            r.violations.append(Violation(
                "imputation_excessive", nom,
                f"« {nom} » : {int(round(comble * n_ap))} valeurs imputées "
                f"({comble * 100:.1f}%), budget {budget * 100:.1f}% — "
                f"au-delà, la variable est fabriquée plutôt que mesurée",
                mesure=round(comble, 4)))

        # Masse ponctuelle : seulement là où des vides ont été comblés, et
        # plafonnée par ce qui a été comblé — au-delà, le gain vient d'un
        # renommage, qui n'est pas une perte d'information.
        if comble <= 1e-9:
            continue
        try:
            av = origine[nom].dropna().astype(str).value_counts()
            ap = df[nom].dropna().astype(str).value_counts()
        except Exception:
            continue
        gains = ((ap - av.reindex(ap.index, fill_value=0)) / n_ap).clip(upper=comble)
        pics = gains[gains > budget + 1e-9].sort_values(ascending=False)
        if len(pics):
            r.violations.append(Violation(
                "masse_ponctuelle", nom,
                f"« {nom} » : le remplissage s'est concentré sur la seule valeur "
                f"« {pics.index[0]} », qui gagne {pics.iloc[0] * 100:.1f}% des "
                f"lignes — distribution écrasée sur un point",
                mesure=round(float(pics.iloc[0]), 4),
                exemples=[str(x) for x in pics.index[:3]]))


def noter(r: Rapport) -> int:
    """0–100, plafonné dès qu'une violation bloquante existe.

    Le plafond est l'essentiel : sans lui, un score agrégé finit toujours par
    noyer un défaut rédhibitoire sous une majorité de contrôles réussis, ce qui
    est précisément comment on obtient 100/100 sur des données inutilisables.
    """
    penalite = sum(POIDS.get(v.code, 5) for v in r.violations)
    score = max(0, 100 - penalite)
    if r.bloquantes:
        score = min(score, PLAFOND_BLOQUANT)
    return int(score)
