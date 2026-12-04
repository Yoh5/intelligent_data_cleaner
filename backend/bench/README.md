# Le banc de mesure

**La question :** après exécution, les données sont-elles réellement prêtes à
l'usage ? Et quand un nettoyeur dit « prêt », a-t-il raison ?

On ne peut pas y répondre sur un fichier réel : personne ne connaît la bonne
valeur de chaque cellule. Le banc la fabrique. Il part d'une table dont chaque
cellule est connue, y injecte des défauts nommés et localisés, passe le fichier
dans un nettoyeur, puis compare chaque cellule livrée à la vérité.

```bash
cd backend
python -m bench.run                          # deux jeux, quatre nettoyeurs
python -m bench.run --graines 7 8 9 --json resultats.json
pytest tests/test_banc.py                    # rejoué en CI sur une table synthétique
```

## Ce qui est mesuré

| mesure | définition |
|---|---|
| défauts corrigés | cellules abîmées rendues à leur vraie valeur |
| cellules saines **cassées** | cellules intactes que le nettoyage a abîmées — le dégât que personne ne voit |
| inventées silencieuses / déclarées | une valeur posée là où la vérité est « inconnu » ; *déclarée* si une colonne `<col>_impute` la signale |
| doublons restants, lignes perdues | au niveau de la ligne |
| **verdict juste ?** | le nettoyeur dit « prêt » : le banc est-il d'accord ? |

« Prêt à l'usage » est défini une fois, dans `mesure.py`, et sévèrement : un
nombre a un point décimal, un entier pas de `.0`, une date est ISO, un code
garde ses zéros, l'inconnu est une cellule vide. Pour un chargement en base
rien ne doit être inventé ; pour un modèle, combler est permis **si c'est déclaré**.

## Les défauts injectés

Marqueurs de vide (`N/A`, `inconnu`, `?`…), espaces de bord, casse (`rabat`,
`RABAT`), virgule décimale, dates `jj/mm/aaaa` au milieu de dates ISO, lignes
recopiées. Et des **pièges jamais abîmés** : codes à zéro initial, identifiants,
booléens, valeurs extrêmes vraies. Une différence sur eux ne peut venir que du
nettoyeur.

## Résultats du 16/11/2026 (graines 7, 8, 9 — identiques à une cellule près)

Jeu synthétique, 1 000 lignes + 30 doublons, 261 défauts :

| nettoyeur | corrigés | saines cassées | inventées silencieuses | prête ? | se dit prêt ? |
|---|---|---|---|---|---|
| passe sous contrat, usage base | **100 %** | **0** | 0 | oui | oui — juste |
| passe sous contrat, usage modèle | **100 %** | **0** | 0 (50 déclarées) | oui | oui — juste |
| ancienne boucle (`/agent-clean`) | 59 % | 1 058 | 0 | non | **oui — faux** |
| carnet pandas en dix minutes | 44 % | 108 | 36 | non | ne dit rien |

Titanic (714 lignes complètes, distributions réelles), 203 défauts :

| nettoyeur | corrigés | saines cassées | inventées silencieuses | prête ? | se dit prêt ? |
|---|---|---|---|---|---|
| passe sous contrat, usage base | **100 %** | **0** | 0 | oui | oui — juste |
| passe sous contrat, usage modèle | **100 %** | **0** | 0 (35 déclarées) | oui | oui — juste |
| ancienne boucle | 80 % | 18 | 35 | non | **oui — faux** |
| carnet pandas | 68 % | 18 | 25 | non | ne dit rien |

**Lire les 1 058 cellules cassées de l'ancienne boucle honnêtement :** 950 sont
des entiers réécrits `75.0` — une colonne INTEGER les refuserait, mais c'est un
défaut de forme. Le dégât de fond : **83 codes client amputés de leur zéro
initial** et 25 âges inventés.

## Ce que le banc a trouvé dans la passe sous contrat — corrigé

1. **Les dates mélangées étaient abandonnées.** Une colonne à 95 % ISO et 5 %
   `jj/mm/aaaa` sortait en texte, contrat « tenu, 100/100 », et les 40 dates
   françaises restaient illisibles pour une base. Cause : pandas déduit le
   format de la première valeur et met les autres à vide. `contract.lire_dates`
   lit maintenant chaque format à part.
2. **Une imputation sous 5 % était silencieuse.** L'indicatrice n'était posée
   qu'au-delà de 5 % ; sur Titanic, 35 âges (4,9 %) étaient comblés sans trace
   et le contrat se disait tenu. Elle est posée dès la première valeur comblée.

Avant correction, le verdict de la passe était **faux deux fois sur quatre**.

## Limites — à lire avant de citer ces chiffres

- **J'ai écrit l'outil ET le banc.** Le 100 % de la passe sous contrat veut dire
  « aucun des défauts que j'ai pensé à injecter ne lui résiste », pas « elle
  nettoie tout ». Le banc devient utile à mesure que ses défauts dépassent ce
  que l'outil sait déjà faire.
- **Six familles de défauts seulement.** Manquent : séparateurs de milliers,
  négatifs comptables `(1200)`, fautes de frappe dans les catégories (`Casblanca`),
  quasi-doublons, unités mélangées, extrêmes qui SONT des fautes, encodages.
- **Deux jeux.** Un synthétique, un réel (Titanic, non versionné).
- **Pas encore de comparaison avec Great Expectations, Pandera ou Soda.** Ce
  sont des vérificateurs plutôt que des nettoyeurs : la comparaison juste porte
  sur la DÉTECTION des défauts, à ajouter.

## Série dure — prévisions figées le 04/12/2026, AVANT toute mesure

`bench/defauts_durs.py`, `python -m bench.run --serie durs`. Six familles que la
série simple n'avait pas : séparateurs de milliers (`1 234.56`, `1,234.56`),
unités collées (`123.45 €`, `MAD 123.45`), sentinelles numériques de l'inconnu
(`-999`, `9999`), fautes de frappe dans une catégorie (`Rbat`), mojibake (`FÃ¨s`),
quasi-doublons (une copie dont une catégorie ne diffère que par la casse ou des
espaces). Écrites par l'auteur de l'outil : la limite déjà dite tient toujours.

Ce que j'attends de la **passe sous contrat** (usage base), famille par famille :

| famille | prévision | pourquoi |
|---|---|---|
| milliers | **manquée** | rien dans la passe ne lit un séparateur de milliers ; la virgule seule est lue comme décimale |
| unite | **manquée** | la colonne devient mixte : elle reste texte ou ces cellules sont vidées |
| sentinelle | **manquée** | `-999` est un entier valide ; rien ne dit que c'est l'inconnu |
| faute | **manquée** | aucune correction de fautes, et c'est voulu (une catégorie rare est peut-être juste) |
| mojibake | **manquée** | le fichier est lu en UTF-8 valide : rien ne signale l'erreur |
| quasi_doublon | **retiré** | casse et espaces sont réparés avant la déduplication |

Les deux hypothèses qui comptent, plus que le taux de réparation :

- **HD1 — le verdict reste juste.** Quand la passe ne répare pas, elle doit dire
  « contrat non tenu ». Réfutée si elle se dit prête alors que le banc dit non.
- **HD2 — aucune cellule saine cassée.** Réfutée si un seul piège change (code à
  zéro initial, identifiant, booléen, valeur extrême vraie, catégorie rare juste).

L'ancienne boucle et le carnet pandas sont mesurés aussi, sans prévision écrite.

## Série dure — résultats du 04/12/2026 (graines 7, 8, 9 ; `bench/resultats-durs.json`)

| jeu | nettoyeur | défauts corrigés | saines cassées | doublons restants | verdict de l'outil | le banc dit prête ? |
|---|---|---|---|---|---|---|
| synthétique | contrat base | 1-2 / 110-111 | 0, 0, **5** | 0, 0, **15** / 30 | non tenu (55) | non — **juste, mais pour une autre raison** |
| synthétique | contrat modèle | 1-2 / 110-111 | 0, 0, **5** | 0, 0, **15** / 30 | **tenu, 100/100** | non — **FAUX** |
| synthétique | ancienne boucle | 20-26 / 111 | ~2 100 | 15 / 30 | qualité 85 | non |
| synthétique | carnet pandas | 1-2 / 111 | ~1 070 | 30 / 30 | — | non |
| Titanic | contrat base | 0 / 82 | 0 | 0 / 21 | non tenu (55) | non — juste, pour une autre raison |
| Titanic | contrat modèle | 0 / 82 | 0 | 0 / 21 | **tenu, 100/100** | non — **FAUX** |
| Titanic | ancienne boucle | 27-30 / 82 | ~64 | 0 / 21 | **qualité 100** | non — FAUX |
| Titanic | carnet pandas | 0 / 82 | 18 | 11 / 21 | — | non |

**Les prévisions par famille : 5 sur 6 justes.** milliers, unités, sentinelles,
fautes et mojibake : manqués partout, comme prévu. Quasi-doublons : retirés dans
5 cas sur 6, pas dans le 6e (voir plus bas) — prévision fausse une fois.

**HD1 RÉFUTÉE.** L'usage *modèle* se dit « contrat tenu, 100/100 » dans les 6 cas
alors que la sortie n'est pas prête. Et l'usage *base* ne dit « non tenu » qu'à
cause de la clé absente : retirez cette exigence et il dirait « tenu » lui aussi.
Le mécanisme : le contrat est **inféré du fichier abîmé**. Devant `MAD 29` et
`7.65 €`, il recule `age`, `fare` et `montant` sur le type `string` — et l'écrit
honnêtement dans ses arbitrages (« convertir mettrait ces valeurs à vide ») —
puis vérifie la sortie contre ce contrat reculé, qu'elle tient. `-999` est un
entier valide : la colonne `age` le garde, signalé seulement comme valeur hors
de l'intervalle plausible. Le verdict est juste **par rapport au contrat**, faux
**par rapport à l'usage**. C'est la limite du « contrat tiré du fichier » : il
ne peut pas exiger ce que le fichier ne montre pas.

**HD2 RÉFUTÉE une fois sur 6** (graine 9, 5 villes livrées en majuscules), et la
cause est une **interaction de défauts** : une seule cellule en mojibake, `FÃ¨s`,
dont un quasi-doublon donne `FÃ¨S`. `contract.casse_ordinaire("FÃ¨s")` est faux
(`capitalize()` minusculise le `Ã`), donc `casse_porteuse` juge que la casse de
**toute** la colonne `ville` porte un sens — comme pour un code Zeek — et coupe
la réparation de casse pour toute la colonne. D'où les 5 villes en majuscules et
les 15 quasi-doublons non retirés. Le principe « dans le doute on ne fusionne
rien » a fonctionné comme écrit ; c'est le doute qui était mal fondé.

**Ce qui tient :** aucune invention silencieuse, aucune ligne perdue, et la passe
ne casse rien quand elle ne comprend pas (sauf l'interaction ci-dessus). Elle ne
*répare* presque rien de cette série : elle la *laisse passer en texte*.

**Pistes, non faites (à décider) :**
1. un contrat **déclaré** plutôt qu'inféré pour les colonnes qu'on sait numériques
   (`--contrat`), et le dire dans le verdict quand une colonne a reculé sur `string` ;
2. faire d'un recul de type une **violation** pour les usages *base* et *modèle*
   (une colonne de montants en texte n'est prête pour aucun des deux) ;
3. détecter le mojibake (`Ã`, `Â` suivis d'un octet de continuation) et le
   signaler — avant que `casse_porteuse` ne s'en serve ;
4. lire milliers et unités : une décision de convention, comme `(1200)`, donc à
   proposer, pas à appliquer d'office.

## Correction du 04/12/2026 : une quantité en texte bloque base et modèle

Piste 2 appliquée. `contract.nombres_habilles` compte, dans une colonne déclarée
texte, les valeurs qui sont des nombres écrits avec une unité ou des milliers
groupés — **seulement si toute la colonne est faite de nombres** (nus ou
habillés), ce qui laisse `StockCode` (`15044B`) reculer sur `string` comme avant.
Les usages `base` et `modele` portent `Contrat.quantites_typees=True` ;
`verify` lève alors la violation bloquante `quantite_en_texte`. Rien n'est
converti : la virgule qui groupe des milliers reste une convention à confirmer.

Re-mesure (`bench/resultats-durs-v2.json`, graines 7, 8, 9) : le verdict de la
passe est **juste dans 12 cas sur 12** (« non tenu » partout, la sortie n'est
jamais prête), contre 6 sur 12 avant. Série simple inchangée : 100 %, 0 cellule
cassée, « tenu 100/100 » juste. HD1 l'était donc pour une raison réparable.

Restent ouverts : sentinelles `-999` (signalées hors plage, pas bloquantes),
fautes de frappe, mojibake et son effet sur `casse_porteuse` (pistes 3 et 4).

## Comparaison avec Great Expectations et Pandera — prévisions figées le 04/12/2026, AVANT mesure

`bench/validateurs.py`, lancé dans un environnement à part (ces deux bibliothèques
ne sont pas des dépendances du projet) : Great Expectations 1.25.0, Pandera 0.36.0,
pandas 2.3.3. **Ce sont des validateurs : ils détectent, ils ne réparent rien.** La
comparaison porte donc sur la détection, cellule par cellule : part des cellules
abîmées que l'outil désigne (ligne + colonne), et nombre de cellules saines
désignées à tort. Mêmes échantillons que le banc (graines 7, 8, 9, séries simple
et dure, jeux synthétique et Titanic), fichier relu **en texte** comme le fait la
passe sous contrat.

Trois régimes :

1. **Schéma expert**, écrit à la main depuis la table de vérité, sous la forme
   idiomatique de chaque outil : type (Pandera : `coerce` ; GE : expression
   régulière, faute de contrôle de type par valeur sur du texte), domaine exact des
   catégories et booléens, `^\d{5}$` pour le code client, intervalle min-max de la
   vérité, `AAAA-MM-JJ` pour les dates, non-nullité hors colonnes nullables,
   identifiant unique. C'est le meilleur cas : quelqu'un connaît déjà les données.
2. **Schéma inféré d'un lot propre précédent** (Pandera `infer_schema` sur une
   autre table de vérité, graine + 50) : le flux « profiler le dernier bon lot,
   valider le suivant ». GE 1.x n'a plus de profileur : régime non mesuré pour GE.
3. La **passe sous contrat** d'IDC, pour mémoire : son contrat est inféré du
   fichier abîmé lui-même, sans connaissance extérieure.

Prévisions :

- **V0 — les schémas experts passent sur la vérité** (0 cellule désignée). Sinon
  le schéma est faux, corrigé avant toute mesure, et c'est écrit ici.
- **V1 — schéma expert, série simple** : GE désigne ~100 % des cellules abîmées.
  Pandera aussi, **sauf les espaces autour des nombres**, que la conversion tolère
  (`float(" 12.5 ")` passe).
- **V2 — schéma expert, série dure** : fautes, mojibake de catégorie, unités et
  milliers désignés par les deux (domaine, type). **Sentinelles** : GE 0 % localisé
  (l'intervalle sur une colonne texte lève une erreur sans désigner de cellule) ;
  Pandera 100 % sur l'`age` synthétique, **0 %** sur l'`age` du Titanic, où une seule
  unité (`MAD 14`) fait échouer la conversion et tombe le contrôle d'intervalle.
  Mojibake dans `name` (texte libre) : 0 % pour les deux, rien ne le décrit.
- **V3 — schéma inféré d'un lot propre** (Pandera) : il détecte le type et
  l'intervalle, pas les domaines (fautes et mojibake manqués), et ses bornes min-max
  d'un lot propre désignent à tort des valeurs vraies du lot suivant (faux positifs
  > 0 sur `montant`, `fare`).
- **Synthèse attendue** : avec quelqu'un qui écrit le schéma, GE et Pandera
  détectent ce qu'IDC manque (fautes, mojibake, sentinelles) — la connaissance est
  dans le schéma, pas dans l'outil ; sans elle, ils ne font pas mieux. Et aucun des
  deux ne livre un fichier réparé.

## Comparaison avec Great Expectations et Pandera — résultats du 04/12/2026

`bench/resultats-validateurs.json`, graines 7, 8, 9 cumulées. Part des cellules
abîmées **désignées** (ligne + colonne) ; doublons : part des lignes doublées dont
l'identifiant est désigné. Faux positifs : cellules saines désignées.

**Série simple**

| famille | GE expert | Pandera expert | Pandera inféré d'un lot propre |
|---|---|---|---|
| espaces | 693/777 (89 %) | 408/777 (53 %) | 0 % |
| casse | 100 % | 100 % | 0 % |
| virgule décimale | 100 % | 100 % | 100 % |
| marqueur de vide | 100 % | 100 % | 57 % |
| date jj/mm/aaaa | 100 % | 100 % | 0 % |
| doublon | 100 % | 100 % | 0 % |
| faux positifs | 0 | 0 | 0 |

**Série dure**

| famille | GE expert | Pandera expert | Pandera inféré | passe sous contrat (IDC) |
|---|---|---|---|---|
| faute de frappe | 100 % | 100 % | 0 % | non nommée |
| mojibake (catégorie) | 100 % | 100 % | 0 % | non nommé |
| milliers | 100 % | 100 % | 100 % | bloquant (`quantite_en_texte`) |
| unité collée | 100 % | 100 % | 100 % | bloquant (`quantite_en_texte`) |
| sentinelle, synthétique | **0 %** | 100 % | 100 % | signalée hors plage, non bloquante |
| sentinelle, Titanic | **0 %** | **0 %** | **0 %** | rien (colonne reculée en texte) |
| quasi-doublon | 100 % | 100 % | 0 % | retiré 5 fois sur 6 |
| faux positifs | 0 | 0 | 1 | — |

**Prévisions : V1 et V2 justes, V0 et V3 en partie fausses.**

- **V0 en partie réfuté pour GE.** Le schéma expert ne désigne aucune cellule sur la
  vérité, mais `ExpectColumnValuesToBeBetween` **lève une erreur** sur toute colonne
  numérique lue en texte, même parfaite : `age`, `montant`, `fare`, `pclass`. Sur ce
  flux, le verdict global de GE est donc « échec » sur un fichier propre, et c'est
  pour la même raison qu'il localise 0 sentinelle. Pandera convertit d'abord
  (`coerce`) et passe la vérité sans rien désigner.
- **V1 juste.** Pandera manque les espaces autour des nombres (sa conversion les
  tolère) ; GE comme Pandera manquent ceux de `name`, texte libre que rien ne décrit.
- **V2 juste, y compris le cas Titanic** : une seule valeur `MAD 14` fait échouer la
  conversion de `age` chez Pandera, et le contrôle d'intervalle tombe pour toute la
  colonne (`TypeError`) — les 51 sentinelles passent. Un défaut en masque un autre.
- **V3 en partie réfuté** : un seul faux positif en 3 graines (prévu : plusieurs).
  Le reste est juste : sans domaine, fautes, mojibake, casse et dates passent ; les
  marqueurs `N/A`, `NA`, `null` sont avalés comme vides par la lecture par défaut de
  pandas, avant tout contrôle (57 % seulement désignés).

**Ce que ça dit d'IDC.** Avec un schéma écrit par quelqu'un qui connaît les données,
GE et Pandera désignent les fautes et le mojibake qu'IDC ne nomme pas : la
connaissance est dans le schéma, pas dans l'outil. Sans elle (schéma inféré), Pandera
détecte la même chose qu'IDC — types et intervalles — et rate le reste. Aucun des
deux ne répare : ils disent *où*, IDC dit *où* puis livre le fichier réparé ou refuse
en le disant. La piste qui en découle pour IDC : accepter un **domaine déclaré** pour
une catégorie (`ContratColonne.domaine` existe déjà ; c'est l'inférence qui ne le
propose pas d'office, pour une bonne raison — voir `contract_infer`).

**Correction du banc trouvée en route.** 4 « fautes » sur 111 étaient l'inversion
des deux `r` de « Marrakech » : la cellule restait identique à la vérité. Elles
expliquaient les « 1-2 fautes corrigées » attribuées à la passe sous contrat plus
haut ; elle en corrige en fait **0**, comme prévu. `_faute` perd une lettre quand
les deux lettres sont identiques ; `resultats-durs-v2.json` est re-mesuré avec ce
générateur (verdict toujours juste 12/12).

## Domaine proposé quand une variante est suspecte — prévisions figées le 04/12/2026, AVANT mesure

Un domaine copié des modalités observées est satisfait par construction : il ne
contrôle rien (c'est pourquoi l'inférence ne le propose pas d'office). Ce qui
donne l'avantage à GE et Pandera, c'est un domaine **qui exclut quelque chose**.
Règle : dans une colonne `category`, une modalité est **suspecte** si une autre
modalité est au moins 10 fois plus fréquente et qu'elle en est soit une graphie à
une opération près (lettre perdue, ajoutée, changée, deux lettres inversées ;
modalités de 4 lettres et plus, casse ignorée), soit la même mal décodée (UTF-8
relu en Latin-1 ou cp1252). S'il y en a, l'inférence propose le domaine des autres
modalités (une graphie par groupe de casse), et le dit. Rien n'est corrigé : une
modalité rare peut être juste. Un domaine déclaré sert aussi à harmoniser la casse
(`rabat` → la graphie du domaine), ce qui contourne `casse_porteuse`.

- **DOM1** — série dure : fautes et mojibake des colonnes `category` nommés
  (`hors_domaine`) dans les 6 cas ; verdict toujours juste 12/12.
- **DOM2** — graine 9 : plus aucune cellule cassée, quasi-doublons tous retirés
  (l'interaction mojibake → `casse_porteuse` disparaît).
- **DOM3** — série simple inchangée : 100 %, 0 cassée, « tenu » juste.
- **DOM4** — corpus public (5 fichiers) et corpus de pathologies : aucune valeur
  légitime déclarée suspecte. Réfutée au premier faux suspect.

## Domaine proposé sur variante suspecte — résultats du 04/12/2026

`bench/resultats-durs-v3.json`, `bench/resultats-simple-v3.json` (graines 7, 8, 9).

- **DOM1 juste** : dans les 6 cas de la série dure, le verdict nomme exactement les
  cellules abîmées des colonnes de catégories (`hors_domaine`, 40/40 sur `ville`,
  10/10 sur `sex`), avec des exemples (`Caasblanca`, `femlae`, `FÃ¨s`). Toujours
  **non corrigées** : c'est voulu. Verdict juste 12/12.
- **DOM2 juste** : 0 cellule saine cassée et 0 quasi-doublon restant dans les 12
  cas (graine 9 : 5 cassées et 15 doublons avant). Il a fallu deux retouches en
  route : réunir entre elles les graphies d'une même valeur hors domaine (`Rbat` /
  `RBAT` restaient en double), et juger la casse sur les seules valeurs saines.
- **DOM3 juste** : série simple inchangée, 100 %, 0 cassée, « tenu 100/100 » juste.
- **DOM4 RÉFUTÉE au premier passage**, puis corrigée et re-vérifiée. Sur
  `zeek-conn-20k.csv` lu comme un CSV ordinaire, la règle déclarait suspects
  `RSTRH` (un état Zeek légitime, à une lettre de `RSTR`), 25 adresses IP et 25
  codes `history`. Une lettre d'écart n'a de sens qu'entre des **mots**. Une colonne
  est désormais traitée en codes — et rien n'y est soupçonné — si la casse y porte
  un sens, si une valeur a une casse mêlée (`ShADTdtR`), ou si aucune n'a de
  minuscule ; une modalité qui contient un chiffre n'est jamais comparée. Après
  correction : 0 suspecte sur les 9 fichiers réels (5 publics, 4 de sécurité),
  verdicts inchangés. Ces cas sont figés dans `tests/test_domaine_suspect.py`.

Limite : `Tanger` présente 3 fois, sans voisine, n'est jamais soupçonnée — une
faute sur une modalité rare passe ; et `McDonald` ferait traiter la colonne en
codes (casse mêlée), ce qui coupe la détection sans rien casser.

## Sentinelles numériques — prévisions figées le 04/12/2026, AVANT mesure

Règle, mesurée par la vérification seule (`contract.sentinelles_numeriques`, sans
consulter l'inférence) : dans une colonne, une valeur **faite de 9** (`99`, `-999`,
`9999`, éventuellement `.0`), **répétée** au moins deux fois et **hors de
l'intervalle interquartile ×3 des autres valeurs** est la marque d'un inconnu.
Violation `sentinelle_numerique`, non bloquante mais qui fait dire « non tenu ».
Rien n'est vidé d'office (`999` est parfois un vrai montant) : déclarées dans le
contrat (`ContratColonne.sentinelles`), elles deviennent des vides à la réparation,
et la vérification ne compte pas ces vides comme des valeurs détruites.

- **SEN1** — série dure : sentinelles nommées dans les 6 cas, avec exactement le
  nombre injecté (25 par graine sur le synthétique, 17 sur le Titanic, où `age`
  est restée en texte à cause des unités).
- **SEN2** — 0 sentinelle signalée sur les 9 fichiers réels et sur la série simple
  (verdicts inchangés). Réfutée au premier faux signal.
- **SEN3** — déclarées, elles deviennent des vides : plus de violation
  `sentinelle_numerique`, pas de `valeurs_detruites`.

## Sentinelles numériques — résultats du 04/12/2026

`bench/resultats-durs-v4.json`, `bench/resultats-simple-v4.json`.

- **SEN1 juste** : nommées dans les 6 cas, avec exactement le nombre injecté
  (25/25 par graine sur le synthétique, 17/17 sur le Titanic — `age` en texte).
- **SEN2 RÉFUTÉE au premier passage**, puis corrigée. UCI Adult : `hours_per_week
  = 99` (85 lignes) était signalé. Ce n'est pas un inconnu mais un **plafond de
  saisie** (« 99 heures ou plus ») : 98, 97… existent juste en dessous. Règle
  ajoutée : la valeur doit être **isolée** — plus de 3 écarts interquartiles entre
  elle et la valeur réelle la plus proche. Après correction : 0 signal sur les 9
  fichiers réels, série simple inchangée (100 %, « tenu » juste 12/12).
- **SEN3 juste** : déclarées (`--sentinelles age=-999,9999`, ou `sentinelles` dans
  le contrat JSON), elles deviennent des vides ; ni `sentinelle_numerique` ni
  `valeurs_detruites` (`tests/test_sentinelles.py`).

Limite : seules les valeurs « tout en 9 » sont cherchées. `-1`, `0` ou `-9998`
comme code d'inconnu passent ; les deviner sur la seule forme ferait autant de faux
signaux que de vrais.

## Milliers à la française (issue #1) — prévisions figées le 04/12/2026, AVANT mesure

La famille `milliers` de la série dure ne connaissait que `1 234.56` et
`1,234.56`. Elle tire désormais parmi cinq écritures : espace, virgule (décimale
point), et à la française espace, espace fine insécable U+202F et point (décimale
virgule) : `1 200,5`, `1 200,5`, `1.200,5`. Ajoutée à la série dure et non à la
série simple, pour que les résultats du 16/11 restent reproductibles.

- **MIL1** — `nombres_habilles` ne connaît que la décimale point : une seule cellule
  `1 200,5` lui fait dire « pas une colonne de nombres », donc plus de
  `quantite_en_texte` sur `montant`. Le verdict reste « non tenu » grâce aux
  autres violations (unités, sentinelles…), mais `montant` n'est plus nommé.
- **MIL2** — aucune cellule cassée : la passe laisse la colonne en texte, elle ne
  lit pas `1.200,5` comme 1,2.
- Si MIL1 se confirme, la correction est d'apprendre la décimale virgule à
  `nombres_habilles` — et c'est mesuré à nouveau ensuite.

## Milliers à la française (issue #1) — résultats du 04/12/2026

`bench/resultats-durs-v5.json`. **MIL1 juste** : avant correction, `montant` n'était
plus nommé dans aucune des 3 graines (une seule cellule `1 200,5` suffisait) ; le
verdict restait « non tenu » seulement grâce à `ville` et `age`. **MIL2 juste** :
0 cellule cassée. Correction : `nombres_habilles` connaît la décimale virgule
(milliers : espace, U+00A0, U+202F ou point). Après : `quantite_en_texte` sur
`montant` dans les 3 graines, verdict juste 12/12, 0 cassée, 0 doublon restant,
0 signal sur les 9 fichiers réels. Rien n'est converti : `1.200` reste ambigu
(1,2 ou 1 200), c'est une convention à déclarer.

## Journaux Zeek en JSON (issue #3) — prévisions figées le 04/12/2026, AVANT mesure

Un journal Zeek en JSON (`LogAscii::use_json=T`) n'a pas de ligne `#types` : il faut
**inférer** ce que le TSV déclare. Deux sources, dans cet ordre : une table des
champs standard de Zeek (nom → type, par type de journal quand le nom est ambigu :
`host`, `version`, `service`, `from`, `path`), puis le type des valeurs JSON (booléen,
entier, flottant, liste, adresse IP, date ISO). La note du rapport dit, champ par
champ, d'où vient le type.

Mesure : les 34 journaux réels de `corpus-public/securite/zeek` (5 000 lignes
chacun), convertis en JSON comme Zeek l'écrirait (champ non renseigné omis,
conteneur vide `[]`), puis passés au contrat ; on compare au même journal en TSV.
La table est construite sur **la moitié paire** des journaux et mesurée sur la
**moitié impaire**, pour ne pas mesurer une table sur les fichiers qui l'ont faite.

- **ZJ1** — échantillon `conn` du test : même contrat (types, bornes, formes), même
  verdict qu'en TSV.
- **ZJ2** — moitié impaire, valeurs JSON seules (sans table) : au moins 80 % des
  champs reçoivent la même colonne de contrat qu'en TSV ; les écarts sont `enum` lu
  `string` (le JSON ne les distingue pas) et `count`/`int` confondus.
- **ZJ3** — avec la table de la moitié paire : ≥ 95 % ; verdict identique au TSV
  sur les 17 journaux impairs.
- **ZJ4** — aucune cellule changée : chaque cellule livrée vaut la cellule reçue.

## Journaux Zeek en JSON (issue #3) — résultats du 04/12/2026

`bench/zeek_json.py`, `bench/resultats-zeek-json.json` : 34 journaux réels, 44 687
lignes, convertis en JSON comme Zeek l'écrit, comparés au même journal en TSV.

| régime de typage | journaux | colonnes de contrat identiques | colonnes absentes du JSON | type faux (colonnes présentes) |
|---|---|---|---|---|
| valeurs JSON seules | 34 | 434/518 (83,8 %) | 72 | 12/446 (2,7 %) |
| valeurs JSON seules | 17 impairs | 229/277 (82,7 %) | 38 | 10/239 (4,2 %) |
| table de la moitié paire | 17 impairs | 231/277 (83,4 %) | 38 | 8/239 (3,3 %) |
| table livrée (les 34, circulaire) | 34 | 518/518 | 0 | 0 |

- **ZJ1 juste** : l'échantillon `conn` donne le même contrat (types, bornes, formes,
  nullabilité, clé) et le même verdict qu'en TSV, pour les usages base, tableau et
  modèle (`tests/test_zeek_json.py`).
- **ZJ2 juste en chiffre** (82,7 % ≥ 80 %) **mais pas pour la raison prévue** : la
  première cause d'écart n'est pas `enum`/`string` mais les **colonnes absentes**.
  Un champ jamais renseigné dans les 5 000 lignes n'apparaît pas du tout en JSON ;
  sa colonne disparaît (38 sur 277). Parmi les colonnes présentes, les types faux
  sont bien `enum` lu `string` (7) — plus 3 ports lus comme compteurs, non prévus.
- **ZJ3 RÉFUTÉE** (83,4 % contre ≥ 95 % prévus). Chaque fichier est un type de
  journal différent : la moitié paire ne dit rien des champs propres aux impairs,
  ni de leur liste. La table n'aide que pour un type de journal **déjà vu** — d'où
  la table livrée, construite sur les 34 types, qui rétablit les colonnes absentes
  et les types (100 %, mesure circulaire, pour mémoire). Verdict identique au TSV
  dans **34/34** journaux, avec ou sans table.
- **ZJ4 juste** : 0 cellule changée sur 44 687 lignes.

Deux défauts trouvés en route, corrigés et figés en test : `fuid` d'`analyzer.log`
disparaissait (jamais renseigné) et décalait toute comparaison par position ; et un
`ts` ISO 8601 (`json_timestamps=TS_ISO8601`) que la table disait `time` était
converti en nombre, donc entièrement vidé — la vérification l'a signalé
(`valeurs_detruites`, contrat non tenu) ; désormais quand la table contredit les
valeurs JSON, les valeurs l'emportent et l'horodatage reste du texte, fuseau compris.
La détection d'un JSON Zeek demande `ts` et un nom propre à Zeek, ou une majorité de
noms Zeek connus ; sans `ts` (`loaded_scripts`), seul le nom du fichier tranche.
