# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

### Backend (FastAPI)
```bash
cd backend
python -m venv venv && venv\Scripts\activate
pip install -r requirements.txt
uvicorn app.main:app --reload  # http://localhost:8000/docs
```

### Frontend (Next.js 14)
```bash
cd frontend
npm install
npm run dev    # http://localhost:3000
npm run build
npm run lint
```

### Full stack (Docker)
```bash
OPENAI_API_KEY=<key> docker-compose up --build
```

### Tests
```bash
cd backend
pip install pandas numpy openpyxl fastapi "pydantic>=2" pydantic-settings python-multipart httpx openai pytest
pytest tests/ -q   # 344 tests (3 skipped ; les tests sur fichiers réels sont sautés sans corpus-public) : advisor, quality, agent_cleaner, contract, reparer, corpus, preparation, forme, excel, bout-en-bout
```
CI : `.github/workflows/tests.yml` (push/PR). La boucle agentique tourne 100 % offline (conseiller fail-open → rule-based).

## Architecture

Three-step pipeline: upload CSV/Excel → profile & detect issues → pick cleaning strategies → generate standalone Python script.

```
POST /analyze/   → DataProfiler → issues + column metadata
POST /suggest/batch → rule-based strategies per issue (+ LLM advisor picks/justifies)
POST /generate/  → validated, downloadable .py script
POST /auto-clean/ → one-pass autopilot (analyse → pick → script)
POST /agent-clean/ → AGENTIC LOOP: measure quality → clean → re-profile → iterate,
                     keeping the best version (services/agent_cleaner.py + quality.py)
POST /contract-clean/propose → the data contract this file would have to satisfy,
                     given a declared USAGE; changes nothing (contract_infer.py)
POST /contract-clean/  → CONTRACT PASS: repair toward the contract, verify it
                     independently, deliver data + typed Parquet + what is
                     guaranteed and what is not (agent_contrat.py + reparer.py)
GET  /contract-clean/usages → the four usages and their labels
POST /prepare/        → the PREPARATION CHAIN: a standalone sklearn Pipeline,
                     fitted after the split, never on the whole file
                     (services/preparation.py)
```

### Contract pass vs agentic loop — read this before touching either

`/agent-clean` optimises **its own profiler's issue list**: `quality.py` starts
at 100 and subtracts a penalty per detected issue. So the loop maximises "my
profiler no longer complains", which is not the same as "the data is usable".
Measured on a 430-row CSV it reported **100/100** on output where:

- `inconnu` had been imputed into 247 of 400 rows (it was the column's mode, and
  `inconnu` is **not** in `DataProfiler.MISSING_PATTERNS`, which has `Unknown`);
- `Rabat` and `rabat` were still distinct (no case check exists in the profiler);
- a third of a numeric column sat on its median as a point mass;
- every column came out as text.

`/contract-clean/` fixes the objective rather than adding more rules. Three
properties make it work, and all three are load-bearing:

1. **`contract.py` never consults the profiler.** Every check is a measurement on
   the DataFrame. That is what lets a report contradict the cleaner. Keep it that
   way — inference lives in `contract_infer.py` precisely so the dependency only
   goes one way.
2. **A blocking violation caps the score** at `PLAFOND_BLOQUANT` (55). Without the
   cap, one fatal defect drowns under a majority of passing checks, which is
   exactly how 100/100 happened.
3. **Information loss is in the objective.** `lignes_perdues_max` and
   `imputation_max` make over-filling a *violation*, so the repair **refuses**
   rather than fabricating. `reparer.Journal.refus` is the deliverable: it says
   which guarantees the data cannot carry, and why.

Two traps that cost real debugging time, both now covered by tests:

- **Never inherit the profiler's blind spot.** `contract_infer` re-measures the
  void rate (`taux_vide_reel`) and re-infers the type (`type_apres_nettoyage`)
  on the marker-cleaned column. Without this, `age` was declared `string` with a
  30% null ceiling when it is an integer column 62% empty.
- **Measure rates on the post-dedup basis, not the raw file.** Dedup changes the
  denominator: a ceiling computed before the repair was violated by the repair
  itself (49.1% before, 51.0% after). `inferer` builds `base` first for this.

### What real files broke, and what it cost to find out

Everything above was validated on one synthetic 430-row CSV. Running the pass
over seven real files (Telco Churn, Boston Housing, Online Retail, the Bias
Bounty tables) found two defects a synthetic probe cannot produce, both now
covered by tests:

- **A boolean column crashed the profiler.** `pd.api.types.is_numeric_dtype`
  returns True for `bool`, so boolean columns went down the numeric branch into
  the 3xIQR outlier check, where numpy refuses to subtract two booleans. A file
  with 8 boolean columns out of 17 took the whole analysis down. `bool` is now
  classified `categorical`, which is what it is.
- **`numeric-mixed` was taken literally.** The profiler calls a column
  `numeric-mixed` when 70% of a sample parses as a number. On `StockCode` —
  2 684 numeric references and 424 codes like `15044B` — the contract declared
  `integer`, and conversion emptied 424 rows: the contract was violated by its
  own repair. `contract_infer.type_tenable` now declares a numeric, temporal or
  boolean type **only if the column holds it entirely**, and falls back to
  `string` with examples otherwise. *Mixed* does not mean *86% numeric*; it
  means the column holds codes, and a code is not a quantity.

### Two verifier defects found through the UI (15/11/2026)

- **Near-duplicates read as losses.** `_perte_information` counted franc duplicates
  on the RAW file. Rows differing only by case (`rabat`/`Rabat`), edge spaces or a
  void marker (`N/A`/empty) become identical once repaired and are rightly dropped;
  the verifier called them "lost rows", then read the resulting fall of the void
  rate as "imputations" (82 -> 61, contract "not held", nothing invented). It now
  compares against `_base_equivalente(origine)`, built with the **verifier's own**
  row equivalence (strip, casefold, markers -> void) — still without consulting
  the cleaner. Counter-tests keep a real row loss and a real imputation detected.
- **A key-requiring usage was "held" with no key.** `Contrat.cle_exigee` now carries
  the usage's key requirement (set by `contract_infer`, default False so older
  contract JSON still loads), and `verify` raises the blocking `cle_absente`. On the
  public corpus, UCI Adult and US Cities are now *not* loadable as-is (no unique
  column), which is the truth.

The downloadable contract script **imports** `app.services` on purpose (a copy
would drift); its header says how to run it (`PYTHONPATH=backend`), and
`test_le_script_genere_rejoue_la_passe` executes it for real.

### The gate as a command — `app/cli.py`

`python -m app.cli check FILE [--usage base|jointure|modele|tableau] [--contrat X.json] [--json] [--sortie DIR]`,
run from `backend/`. It wraps `agent_contrat.run` and adds nothing to the logic.
**The exit code is the product**: 0 held, 1 not held, 2 undecidable (missing or
unreadable file, unknown usage, invalid contract). Never let a failure exit 1 — it
would read as a verdict. Nothing is written without `--sortie`; `--json` prints the
verdict only (no data, no script). `tests/test_cli.py` runs real subprocesses, because
a test calling `main()` sees neither the real exit code nor the console encoding.
A fixture trap worth remembering: a "no key" file made of 7 repeated rows gains a
unique column once duplicates are dropped, so it tested nothing.

### Joinability — `services/jointure.py`, `python -m app.cli join A B --sur col[=col]`

Diagnoses what a join WOULD do without doing it: real cardinality (n:m is the only
blocking one — it multiplies rows), coverage of the left side (default minimum 1.0,
`--couverture-min` lowers it), inner-join row count, and **near-matches**: orphan keys
that would match after strip / casefold / leading-zero removal. It never repairs them:
whether `00042` and `42` are the same key is a decision. Both files must be read **as
text** (`DataProfiler._load_file(..., True)`), otherwise `01000` and `1000` are already
equal and nothing can be seen. `lignes_resultat` was cross-checked against a real
`pd.merge` on five real cases; keep that property if the counting changes.

### Security logs — what four real files broke (15/11/2026, direction B)

Zeek `conn.log` and three Loghub logs, usage `base`, all reported **held 100/100**
while the output had fabricated or destroyed information. Locked in `tests/test_securite.py`:

- **A date was invented.** A time-only column (`06:55:46`) came out as
  `2026-11-15 06:55:46` — the run date. All date reading now goes through
  `contract.lire_dates`: a value is a date only if it *carries* one (4-digit year, or
  three separated numbers). Never call `pd.to_datetime` directly on user data.
- **Day/month order is read from the column, never assumed.** `01/03/2024` was read
  month-first. A first number > 12 proves day-first, a second proves month-first;
  if neither (or both), the column is ambiguous and is **not converted** —
  `format_date` in the contract settles it.
- **Case-carrying codes were merged.** Zeek `history` lost 17 of 119 values
  (`ShADTdtr` -> `ShADTdtR`; uppercase = originator). `contract.casse_porteuse`
  decides **per column**: one collision group with a mixed-case variant means codes,
  so nothing is merged (`Sr`/`SR` are both ordinary spellings and still distinct
  codes) and a refusal is logged. `ContratColonne.casse_significative=True` forces it.
  Verifier and repair both use the predicate from `contract.py` — the dependency
  still only goes one way.
- A leading zero forbids the *numeric* reading, not the date reading: `est_un_code`
  was blocking `01/03/2024` from ever being tried as a date.

### Zeek native logs — `services/zeek.py`

A Zeek log declares `#fields`, `#types` and `#unset_field`. `agent_contrat.run` and
`/contract-clean/propose` branch on `zeek.est_zeek(content)` and **translate** that
declaration (`zeek.contrat`) instead of inferring: `port` -> integer 0-65535, `addr` ->
forme `ip`, `count` -> non-negative integer, `time`/`interval`/`double` -> number with
**no bound** (signed doubles), text types -> `casse_significative=True`. Only nullability and the `uid` key are measured (uid is
unique in conn.log, repeated in dns/http). Everything is read as text; only the
declared unset marker becomes a void at load. `.log`/`.log.gz` accepted by CLI, API
and UI. Measured: 1,021,950 rows / 122 MB in 72 s, held.

Found on the way, all locked in `tests/test_zeek.py` / `test_cli.py`:

- `FORMES["ipv6"]` only knew `::` at either end; rebuilt and checked against
  `ipaddress`. `FORMES["ip"]` = v4 or v6.
- **`valeurs_detruites` (blocking).** The repair voids what does not hold the declared
  type/form and says so in its journal, but the verifier does not read the journal:
  under the null ceiling, the contract was "held" on an amputated output. The verifier
  now counts voids in output minus voids in its own equivalent base — removals and
  imputations can only lower that count, so a rise is certain destruction (a lower
  bound, no false positive). Skipped when `politique_aberrantes == "vider"`.
- **Bounded decompression.** `zeek.lire(content, max_octets)`: the API passes 25 MB
  (413 beyond), the CLI none. Never `gzip.decompress` an upload in one go.
- **Redirected CLI output is UTF-8** (`isatty()` decides); on Windows the JSON verdict
  written to a file was cp1252. Tests that set `PYTHONIOENCODING` cannot see this.

**Log text is taken literally (34 more real logs, 15/11/2026).** The "known limit"
written here after conn.log — the global `MARQUEURS_VIDES` list still applying to Zeek
text — was dismissed because no such cell existed in 1M conn rows. dns/http/ssh/ntlm
had thousands: `/` (the most requested URI) voided 6,175 times, `none` (SSH's
compression algorithm), `NULL`, `None`. Three contract-level facts now carry this:

- `Contrat.marqueurs_vides` (`None` = global list, so old contract JSON still loads;
  Zeek sets `[]`). Read through `contract.marqueurs_de(contrat)` by the repair, the
  verifier **and** `_base_equivalente` — if the verifier's base kept the global list
  it would count those cells as "already void in input" and never see them destroyed.
- `Contrat.espaces_significatifs` (Zeek: True). `loaded_scripts.log` encodes load depth
  in leading spaces; stripping 506 of them was reported "held 100/100".
- `time`/`interval` had `minimum=0`, which the file never declares: ntp.log failed on
  110 legitimate negative values. Translate the declaration, add nothing to it.

**`pd.to_numeric` is not exact to the last digit** (not Zeek-specific):
`-2.1504318496896954e+09` came out `-2150431849.689696`. `contract._au_chiffre_pres`
re-reads with `float()` any cell longer than 15 chars or carrying an exponent.
`convertir(..., "integer")` casts to `Int64` **before** reindexing, because reindexing
an int64 series through NaN goes via float and rounds above 2^53.

The test that found all of this, and must keep existing:
`test_reel_chaque_cellule_livree_vaut_la_cellule_recue` re-reads the raw file itself and
compares every delivered cell, consulting neither the report nor the repair journal.
A "held" verdict is the tool judging its own output with its own row equivalence;
only an outside comparison catches what that equivalence forgives. When reading the
delivered CSV in a test, use `csv.reader`, not `pd.read_csv`: pandas turns `none`
back into NaN and the test sees nothing.

**Zeek JSON (`LogAscii::use_json=T`)** — `zeek.lire` branches to `lire_json` when the text
starts with `{`, and returns the same text DataFrame (numbers keep their JSON spelling via
`_Entier`/`_Flottant`, bools `T`/`F`, lists joined by `,`, empty list `(empty)`). No `#types`:
types come from `zeek_champs.TABLE` (generated by `python -m bench.zeek_json --ecrire-table`
from the 34 real logs; ambiguous names keyed `journal:champ`), else from the JSON values
(`type_depuis_valeurs`) — and `Entete.sources` makes the report say which. When the table
contradicts the values (ISO `ts` vs `time`), the values win: converting voided the column.
`zeek_champs.CHAMPS` restores fields never set in any line (absent from JSON altogether).
Detection: `ts` + a Zeek-only name, or a majority of known names; without `ts`, only the
file name decides (`est_zeek(content, nom)`). Measured: 34/34 same verdict as TSV, 0 cell
changed; without the table, unseen log types lose their never-set columns.

### Keys are proposed, never decreed — `contract_infer.cles_composites`, `tests/test_cles.py`

A key is a claim about FUTURE files; one file can refute it, never prove it. Three
separate acts, and do not merge them:

- **Adopted** (Zeek): a unique, void-free column whose *name* is an identifier
  (`zeek._IDENTIFIANT`: uid, fuid, id) and whose declared type is not a measure.
  Uniqueness alone adopts nothing — in a 3-row log every column is unique.
- **Proposed**: `Contrat.cles_candidates` (not a clause; `verify` only quotes it in
  the `cle_absente` message). Other unique single columns first; otherwise minimal
  composites — pairs, triples **only if no pair holds**, constants and single keys
  excluded, pool capped (`CLE_BASSIN`). Only computed when the usage requires a key.
  The CSV path (`inferer`) proposes composites the same way when no single key exists.
- **Declared**: `agent_contrat.run(..., cle=[...])`, CLI `--cle a+b` (unknown column ->
  exit 2, undecidable), UI radiogroup in `Gate.tsx` (`ChoixCle`) which rewrites
  `cle_primaire` in the contract sent to `/contract-clean/`. Changing the choice
  clears the displayed report: it was a verdict on another contract.

Measured on the 35 full logs: 12 adopted, 20 proposed and all 20 held once declared,
3 with no key at all (dns.log: three duplicated answers differ only by `rtt`, which is
sometimes void — that is a finding, not a failure). `uid + trans_depth` for http.log is
the textbook key and was found, but so was `ts + response_body_len` on a 3,000-row
extract: proposals include accidents, which is exactly why they are not adopted.

**`reparer.dedupliquer` no longer makes a key hold by deleting what contradicts it.**
Declaring `uid` as key of a dns.log dropped 2 events out of 5 and delivered a perfect
key, score 85. Beyond `lignes_perdues_max` it now refuses (journal `refus`), removes
nothing, and `verify` raises the blocking `cle_non_unique`. Within budget the old
behaviour stands (first row kept, said to be arbitrary).

### The benchmark — `backend/bench/`, `python -m bench.run`, `tests/test_banc.py`

Answers what the verifier cannot: **is the output actually ready to use, and is the
tool's own verdict right?** Tables whose every cell is known (`bench/donnees.py`:
synthetic + Titanic complete rows), named defects injected and located
(`bench/defauts.py`), every delivered cell compared to the truth (`bench/mesure.py`,
CSV re-read with `csv`, never pandas). Four cleaners: contract pass (base / modele),
the old `/agent-clean` loop, a ten-minute pandas notebook. Results and limits in
`backend/bench/README.md`. No LLM is called (the old loop's advisor is cut).

It found two defects in the contract pass on its first run, both fixed:
- **mixed date formats were abandoned** — pandas infers the format from the first
  value and voids the rest; `lire_dates` now parses ISO, `dd/mm/yyyy` and the rest
  separately;
- **imputation under 5 % was silent** — `SEUIL_INDICATRICE` is now 0: an indicator
  column as soon as one value is filled.

**The CI installs the latest pandas (3.x), local is 2.x.** The date fix first went red
on CI only: under pandas 3, `str.match` returns a nullable boolean that is no longer a
valid setitem key, a Series built from a scalar is read-only, and `to_datetime` accepts
year 1200 then overflows on the ns cast. Before pushing anything that touches pandas
masks or dtypes, run the suite in a throwaway venv with the CI's install line.

**Hard series (`bench/defauts_durs.py`, `--serie durs`, 04/12/2026)** — thousands
separators, glued units, `-999` sentinels, typos, mojibake, near-duplicates. It
refuted the verdict: usage `modele` said "held 100/100" on unusable output, because
the inferred contract retreats `MAD 29` columns to `string` and the output then
holds that weakened contract. Fixed by `Contrat.quantites_typees` (set by usages
`base`/`modele`) + blocking `quantite_en_texte` in `verify`, measured by
`contract.nombres_habilles` — which fires only when EVERY value is a number (bare or
dressed), so code columns like `StockCode` still retreat silently. Still open: one
`FÃ¨s` makes `casse_porteuse` freeze case repair for the whole column — fixed
when a domain is proposed (below).

**Domain proposed only when it EXCLUDES something** (`contract_infer.variantes_suspectes`,
`tests/test_domaine_suspect.py`). A domain copied from observed values checks nothing.
In a `category` column of WORDS, a modality is suspect if another is ≥10x more frequent
and is one edit away (≥4 letters, casefolded) or the same text mis-decoded (UTF-8 read as
cp1252/Latin-1). Then the inference proposes the domain without the suspects; `verify`
names them `hors_domaine`; nothing is corrected. A declared domain now drives case repair
(`rabat` -> domain spelling) instead of `casse_porteuse`, and merges case variants of
out-of-domain values among themselves. **Code columns are never suspected** — a real
conn.log read as CSV flagged `RSTRH` (legit Zeek state), IPs and `history` codes: skip
when case is significant, when any value has mixed case, when no value has a lowercase
letter, and never compare a modality containing a digit.

**Numeric sentinels** (`contract.sentinelles_numeriques`, `tests/test_sentinelles.py`):
`verify` names `sentinelle_numerique` (non-blocking) for an all-9 value (`-999`, `9999`)
that is repeated, outside IQR×3 of the other values AND isolated from them by more than
3 IQR. The isolation rule comes from UCI Adult: `hours_per_week = 99` is a top-code
contiguous with 98, 97…, not an unknown. Nothing is voided unless declared —
`ContratColonne.sentinelles`, CLI `--sentinelles age=-999,9999`, `run(..., sentinelles=)`;
`_base_equivalente` voids declared ones too, or the verifier would call them destroyed.

**I wrote both the tool and the bench.** 100 % means "none of the defects I thought
of survives", not "it cleans everything". Extend the defect catalogue before quoting it.

### Shape: what a value must look like — `contract.FORMES`

A type says what a value **is**; it never says that `999.1.2.3` is not an
address. Four of the five checks in HTB Academy's *Applications of AI in
InfoSec* preprocessing section were already expressible (`domaine` for the
protocol list, `minimum`/`maximum` for ports, bytes and threat level). The
fifth was not, and it is the one that matters on security data.

`ContratColonne.forme` takes a name from `FORMES` (ipv4, ipv6, mac, email,
uuid, url, sha256, md5) or any regex, which must compile at declaration — a
broken regex rejects everything, which reads as an entirely invalid column.

**Inference decides on two measures, not a threshold.** At 75% IPv4, a single
threshold forces an arbitrary call because it ignores what the other 25% are.
Three quarters addresses with two repeated tokens is an address column with
sentinels; three quarters addresses with two hundred distinct strings is not.
Hence `SEUIL_FORME` **and** `RESTE_MAX_DISTINCT`, both quoted in the note.

`reparer.vider_les_hors_forme` runs immediately after the markers pass, for
the same reason that one runs first: an invalid address left in place is a
modality, and a modality can poison a mode. The value becomes a void and falls
under the imputation budget — so a file with a quarter of its addresses
invalid **fails its contract** rather than gaining a fleet of machines that do
not exist. Do not add a default fill for this; the refusal is the feature.

### The preparation chain — `services/preparation.py`

**Read this before adding any scaling, encoding or normalisation anywhere
else.** This module exists because the ban on them was right and the gap was
real at the same time.

The ban: fitting a transformer on the whole file leaks test information into
training. A `StandardScaler` fitted before the split knows the mean of rows it
is meant never to have seen, and every evaluation afterwards is optimistic by
an amount nobody can measure. That reason has not gone away and must not be
traded against convenience.

The resolution: **do not transform the file, emit the chain.** `/prepare/`
returns a standalone script where `train_test_split` comes before `fit` and no
parameter allows the reverse — a parameter that permitted the leak is a
parameter somebody would eventually pass.

Three things are load-bearing:

1. **The type vocabulary is imported from `contract.TYPES`, not copied.** A
   duplicated list diverges, and a type with no role here would fall silently
   into the categorical branch and be one-hot encoded instead of excluded. The
   module asserts the correspondence at import and `test_preparation.py` pins
   it.
2. **The leak test executes the generated script** and compares the mean the
   `StandardScaler` actually learned against the training mean and the
   whole-file mean. An assertion on the script's *text* would pass over code
   that leaks. Checked by introducing the leak deliberately — note that
   `fit(X)` followed by `fit(X_train)` re-fits and erases it, so a sabotage
   must replace the fit, not precede it.
3. **Every exclusion carries its reason**, and the generated script writes
   them in its header. A column that disappears without explanation is a
   column somebody will believe was used. Key, constant, high-cardinality and
   temporal columns are dropped by rule, each with its count.

`MODALITES_MAX = 30` and `LIGNES_MIN = 50` are choices, not laws: declared at
module level, overridable, and written into the generated script so they can
be argued with.

### The pathology corpus — `tests/corpus.py`

Twenty files, **one pathology each**, with a stated expectation and a stated
stake. Real files find what you did not think of; the corpus finds what you did,
and tells you *which* case broke rather than handing you a tangle. `test_corpus.py`
runs them one by one so a failure names itself.

What it found on its first run, all now locked:

- **Leading zeros were being eaten.** `01000` became `1000`, and no type check
  could see it because the column held its declared type perfectly. The cause
  was at load: pandas converts before anything else runs. The contract pass now
  reads everything as text (`analyze_file(..., texte_brut=True)`) and decides
  types itself — the third time in this module that refusing to inherit the
  loader's verdict was the fix. A real file proves it: `SampleSubmission.csv`
  carries Arizona GEOIDs (`04001944902`) that previously became `4001944902`,
  which is exactly what the Bias Bounty brief warns about.
- **A header-only file crashed with a 500.** It now returns 400 and says a file
  with no data rows is normal before a first load and an incident after, and
  that nothing in the file distinguishes the two.
- **Accounting negatives `(1200)` went unflagged.** Stripping the parentheses
  turns a debit into a credit. The inference counts and names them and leaves
  the column as text; converting would mean deciding the file follows that
  convention, and `(A12)` looks the same.

**Writing a corpus case badly is easy.** The GEOID case first used FIPS 40
(Oklahoma), which has no leading zero, so it passed while testing nothing.
A case that cannot fail is worse than no case: it reports safety.

### The public corpus — `corpus-public/`

Five real datasets, downloaded rather than written, and **not versioned** (3.5 MB,
differing licences; the URLs are in `corpus-public/README.md` and re-fetching
takes thirty seconds). `tests/test_corpus_public.py` skips cleanly when the
directory is empty.

They are **data, not code**: they live outside `backend/`, nothing is ever
executed from that directory, and the scripts that read them take paths as
arguments. An interpreter started inside a data directory imports modules from
it, and a file named `json.py` dropped there would run on the first `import json`.

What they caught that the handwritten corpus did not:

- **`?` is missing from `DataProfiler.MISSING_PATTERNS`**, which has `???`. UCI
  Adult uses it on 5.6% of three columns — 1 700 voids that would have passed
  for modalities. The wide re-measure catches it, score 0 to 100.
- **Titanic vindicates the outlier default.** The pass flags `fare` = £512.33
  (three times) and `sibsp` = 8 as outside the plausible interval. Both are
  **real**: the Cardeza party held the most expensive tickets on the ship, and
  the Sage family travelled eleven. A tool that clipped by default would destroy
  the most interesting rows in the most-taught dataset in the field, silently,
  while reporting success. This is the argument for `politique_aberrantes =
  "signaler"`, and it is worth more than the reasoning that produced it.

### Outliers: measured always, declared on request, never silently clipped

The taxonomy of preprocessing lists "smoothing noisy data" under cleaning, and
the pass deliberately does **not** do it by default. Three positions, and the
default is the only one that fabricates nothing:

- `contract_infer.plage_plausible` computes a robust interval (IQR x3, the same
  factor `DataProfiler` uses, so the two never give different counts for one
  column) and the inference **always reports** how many values fall outside it,
  with examples, in `arbitrages`.
- The range is **declared** in the contract only with `proposer_plages=True`.
  Declaring it by default would make the contract unsatisfiable by the file it
  was inferred from — the same self-contradiction as the null-ceiling bug.
- `reparer.traiter_les_aberrantes` honours `ContratColonne.politique_aberrantes`:
  `"signaler"` (default) touches nothing and records a refusal; `"ecreter"` and
  `"vider"` are opt-in and obey the **imputation budget**, because clipping 300
  incomes to the bound invents 300 identical incomes that never existed.

The reason for the default is not timidity: an extreme value is sometimes a typo
and sometimes the most important row in the file — a fraud, an outage, an edge
case — and the column alone cannot tell them apart.

**`pd.api.types.is_numeric_dtype` returns True for `bool`.** This trap has now
closed three times in this project: the profiler's outlier quantiles, then
`plage_plausible`'s interquartile subtraction, then the fix for the second
promoting flag columns to `integer`. It is cut at the root in
`contract._numerique`, which casts bool to float, with guards in
`plage_plausible` and `type_apres_nettoyage`. Any new code that subtracts,
quantiles or clips a column must assume a bool can arrive.

**What the pass still does not do**, and mostly on purpose: the contract pass
itself performs no normalisation, encoding or scaling — that is `/prepare/`'s
job, and it does it by emitting a `Pipeline` fitted on the training split
rather than by touching the file. No multi-source integration and no reshaping; the
contract's key and uniqueness checks are the natural basis for a future
"are these two files joinable" command.

### Performance, measured

**1.8 MB/s for the whole pass** — 500 000 rows / 21 MB in 11.4 s (median of
five runs, sd 0.8 s). Roughly linear. Where the time goes, after optimisation:
inference ~45%, repair ~15%, verification ~8%, profiling and serialisation the
rest.

The inference was halved by removing duplicated work, not by cleverness: the
same `astype(str).str.strip().str.lower()` was recomputed four times per column,
`drop_duplicates` ran twice, and `_numerique` chained four separate
`str.replace` passes where a fast path plus one regex does. `_Colonne` caches
the normalised text and the numeric reading per column; keep using it rather
than reaching for the raw series.

**Do not re-attempt the single-regex marker match.** Replacing
`strip().lower().isin()` with one `fullmatch` over an alternation of all markers
looks obviously better and measured 10.6 s against 9.1 — but run-to-run sd is
0.8 s, so it demonstrated nothing. It is documented in `contract.est_vide` so
nobody spends the afternoon again.

`/contract-clean/` caps uploads at **25 MB**, not the 100 MB the other routes
announce: at 1.8 MB/s a 100 MB file needs nearly a minute, which no ordinary
HTTP request survives — the client would get nothing at all. Going higher needs
background processing with a job id, which is a different product.

`reparer` applies five passes **in a fixed order** — empty markers, whitespace
then case, declared types, dedup, imputation. The order is the safety: clearing
markers first is what makes a mode impossible to poison. There is deliberately
**no loop**: the repairs are deterministic and dependency-ordered, so a second
pass changes nothing, and what remains is either refused on purpose or a failure
to report.

### Backend (`backend/app/`)

**`routers/analyze.py`** — Accepts CSV/Excel (max 100MB), delegates to `DataProfiler`, returns issues + column info.

**`services/profiler.py`** — Core analysis engine. Auto-detects encoding (UTF-8/Latin-1/cp1252) and delimiter (comma/semicolon). Normalizes column names to snake_case. Classifies each column's semantic type: `numeric`, `numeric-mixed`, `categorical`, `id`, `datetime`, `datetime-mixed`, `text`. Detects 25+ null-string patterns beyond NaN. Issue severity: `critical` (>30% missing) / `high` / `medium` / `low`.

**`routers/suggest.py`** — Rule-based strategies per issue type. Each strategy includes `name`, `pros`, `cons`, and `code_preview` (the actual code snippet used for generation). The `recommended` index points to the best strategy.

**`routers/generate.py`** — Assembles a complete, standalone `.py` script from the selected strategies' `code_preview` fields. Validates syntax with Python's `ast` module before returning. Auto-corrects deprecated pandas methods (e.g. `fillna(method='ffill')` → `ffill()`). Generated scripts include their own `detect_encoding`/`detect_delimiter`/`load_data` helpers so they run without this app.

**`routers/execute.py`** — Runs a cleaning script on the uploaded file, in a temp dir, 30s timeout. The script comes from the **client** (the user may edit what was generated), so two barriers apply, in `services/sandbox.py`:
- `subprocess_env()` builds the child environment instead of inheriting it. Before this, the script ran with the server's `OPENAI_API_KEY` and `stdout` was returned to the caller — three lines exfiltrated the key. Keep `APPDATA`/`HOME` in the kept list: Python needs them to find the *user site*, and without them `import pandas` fails.
- `check_script()` refuses anything outside the shape the generator produces (import allowlist, no `eval`/`exec`/`__import__`/`getattr`, no dunder climbing). This is defence in depth, **not a sandbox** — arbitrary Python is arbitrary Python. What protects is the empty environment.

**`config.py`** — `OPENAI_API_KEY` feeds `services/advisor.py` (the LLM picks and justifies a strategy, fail-open to rule-based).

### Frontend (`frontend/`)

Next.js App Router with TypeScript and Tailwind CSS. Single page at `app/page.tsx`, three tabs.

**Default tab — contract gate (`components/Gate.tsx`)**, redesigned 15/11/2026 around
the question "can this file enter the database, and what was refused?": file →
usage (base / jointure / modele / tableau) → `POST /contract-clean/propose` (contract
table + `arbitrages`, nothing changed yet) → `POST /contract-clean/` (verdict, KPIs,
three ledgers garanti / non garanti / refusé exprès, downloads CSV / Parquet / .py /
contract JSON) → optional `POST /prepare/`. Visual language = audit report: IBM Plex
Sans + Mono, registry navy `--stamp`, and three state colours reserved for states only
(`--ok` green, `--danger` red, `--hold` amber — a refusal is a decision, not an error,
so it is never red). Every state also carries an icon and a word. Icons and the hero
diagram are inline SVG in `components/Illustrations.tsx` (currentColor, no emoji).

**Second tab — joinability (`components/Jointure.tsx`)**: two drops, key pairs picked
from `POST /join/colonnes` (sanitised names), then `POST /join/` (`routers/join.py`, a
thin wrapper over `services/jointure.py`, shared with the CLI). Keys are rendered with
`white-space: pre` on a tinted chip so an edge space is visible. The verdict wording
depends on orphans, not only on `joignable`: with a lowered threshold a join can pass
while still dropping rows, and saying "no row lost" there was a bug caught in the browser.

**Third tab — column-by-column cleaning** (the original flow below):

**Component flow:**
1. `FileUpload` — drag-and-drop or click to upload; calls `POST /analyze/`
2. `AnalysisResult` — on mount calls `POST /suggest/batch` to pre-load strategies and auto-select the recommended one per issue. Clicking an issue opens `SuggestionModal` to override the strategy.
3. `SuggestionModal` — shows pros/cons and code preview per strategy; user selects one.
4. `CodeExport` — displays the assembled pipeline steps, triggers `POST /generate/`, then shows/downloads the generated script.

All API calls are in `lib/api.ts`. Two axios instances: `apiFormData` (no Content-Type header, lets axios set the multipart boundary) for file upload; `api` (JSON) for everything else.

### Environment
- `OPENAI_API_KEY` — backend reads from env; not currently used
- `NEXT_PUBLIC_API_URL` — frontend API base URL, defaults to `http://localhost:8000`
- CORS allows `localhost:3000` and `localhost:5173`
- Backend settings via `app/config.py` (pydantic-settings); reads `.env` if present
