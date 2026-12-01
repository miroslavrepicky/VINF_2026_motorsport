# VINF – databáza jazdcov (Motor Sport Magazine × Wikipedia)

Projekt zbiera dáta o pretekároch z Motor Sport Magazine (crawler + extrakcia), extrahuje jazdcov z dumpu anglickej
Wikipédie, oba zdroje spojí (full outer join) a nad výsledkom ponúka dve vyhľadávania:

- **vlastný index** (`indexer_old.py` + `searcher.py`, 1. odovzdanie) – TF-IDF (cosine / smooth), bez IR knižníc,
  nad nespojenými dátami z Motor Sport Magazine,
- **PyLucene** (`pylucene_indexer.py` + `pylucene_searcher.py`) – BM25, frázy, fuzzy, range dotazy, nad spojenými dátami.

## Prehľad pipeline

```
crawler.py ──> data/html/*.html
                  │
                  ├─ extractor.py                (pôvodná verzia bez Sparku)
                  └─ spark_jobs/html_extractor.py (Spark verzia)
                  ▼
            data/drivers.jsonl ──────────────┐
                                             ▼
enwiki dump ──> spark_jobs/wiki_extractor.py ──> data/wiki_drivers.jsonl
                                             │
                  spark_jobs/join_drivers.py ◄┘
                  ▼
            data/joined_drivers.jsonl
                  ├─ indexer.py          ──> data/index/        (jednoduchý index spojených dát)
                  └─ pylucene_indexer.py ──> data/index_lucene/ ──> pylucene_searcher.py

data/drivers.jsonl ── indexer_old.py ──> data/index_old/ ──> searcher.py   (1. odovzdanie, nespojené dáta)
```

## Štruktúra projektu

```
crawler.py  extractor.py  wiki_page.py  matching.py  tokenizer.py
indexer_old.py  searcher.py  indexer.py  pylucene_indexer.py  pylucene_searcher.py
spark_jobs/
    html_extractor.py  wiki_extractor.py  join_drivers.py
Dockerfile  requirements.txt
data/                      (vzniká počas behu)
    html/  wiki/enwiki-latest-pages-articles.xml  drivers.jsonl  wiki_drivers.jsonl
    joined_drivers.jsonl  join_links.jsonl  spark/  index_old/  index/  index_lucene/
```

Spark skripty v `spark_jobs/` si samy nájdu koreňový priečinok projektu (hľadajú `extractor.py`,
`wiki_page.py`, `matching.py` vo svojom priečinku a o úroveň vyššie) a posielajú moduly na executory cez `addPyFile`.
Spúšťajú sa preto z koreňa projektu.

## Požiadavky

- Python 3.10+ a **Java 17+** (kvôli Sparku; pre PyLucene sa Java rieši v Dockeri)
- Docker (len pre PyLucene časť)
- Wikipedia dump `enwiki-latest-pages-articles.xml` (~100 GB rozbalený)

### Inštalácia

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
playwright install chromium       # prehliadač pre crawler
```

`requirements.txt` obsahuje Playwright (crawler) a PySpark (Spark joby). Vlastný index a extractor.py používajú len
štandardnú knižnicu. PyLucene sa cez pip nedá nainštalovať – je v `Dockerfile`.

> **Windows:** Spark potrebuje `winutils.exe` + `hadoop.dll`. Ak ich nemáš, použi fallback prepínače
> (`--reader paths`, `--writer python`, `--reader ranges`), pozri nižšie. Joby vždy vypíšu `WARNING`, keď sa fallback použije.

---

## 1. Crawler

Stiahne HTML stránky jazdcov z `motorsportmagazine.com/database/drivers/` do `data/html/`. Stav crawlu (frontier, done,
failed) sa ukladá do `crawl_state.json`, takže prerušený beh pokračuje tam, kde skončil.

```bash
python crawler.py                       # štart / pokračovanie (BFS)
python crawler.py --strategy dfs        # hĺbkové prehľadávanie
python crawler.py --max-pages 100       # spracuj najviac 100 stránok v tomto behu
python crawler.py --seed <url>          # ďalšia štartovacia URL
python crawler.py --headless            # bez okna prehliadača
python crawler.py --reset               # zahodí stav crawlu (stiahnuté HTML ostáva)
```

Pri prvom spustení sa zobrazí cookie banner – **treba ho ručne potvrdiť v okne prehliadača** (nie v `--headless`),
crawler potom pokračuje sám.

## 2. Extrakcia HTML → `data/drivers.jsonl`

### Pôvodná verzia (bez Sparku)

```bash
python extractor.py                                       # inkrementálne (existujúce záznamy sa zachovajú)
python extractor.py --rebuild                             # od nuly
python extractor.py --input data/html --out data          # vlastné cesty
```

Výstup: `data/drivers.jsonl`, `data/extract_stats.json` (štatistiky a zoznam problémov).

### Spark verzia

```bash
python spark_jobs/html_extractor.py
# alebo
spark-submit spark_jobs/html_extractor.py
```

Voliteľné prepínače:

| prepínač | význam |
|---|---|
| `--partitions N` | počet partícií (default 4 × počet jadier) |
| `--driver-memory 4g` | pamäť JVM drivera (len pri spustení cez `python`) |
| `--reader paths` | fallback bez Hadoopu: workery čítajú súbory samy |
| `--writer python` | fallback bez Hadoopu: výstup zapíše driver |

Výstup: `data/drivers.jsonl`, `data/spark/extract_stats.json`.

## 3. Extrakcia Wikipédie → `data/wiki_drivers.jsonl`

1. Stiahni dump `enwiki-latest-pages-articles.xml.bz2` z <https://dumps.wikimedia.org/enwiki/latest/> a rozbaľ ho do
   `data/wiki/enwiki-latest-pages-articles.xml`.
2. **`data/drivers.jsonl` musí existovať už teraz** (využíva ho cesta `msm_rescue`; bez neho sa vypíše warning a vypne sa).

```bash
python spark_jobs/wiki_extractor.py --limit-mb 2000     # testovací beh na prvých 2 GB
python spark_jobs/wiki_extractor.py                     # celý dump
spark-submit spark_jobs/wiki_extractor.py               # to isté cez spark-submit
```

| prepínač | význam |
|---|---|
| `--limit-mb N` | spracuj len prvých N MB dumpu (test) |
| `--part-mb 128` | veľkosť jedného splitu / tasku v MB |
| `--cores N` | počet paralelných taskov (`local[N]`); zníž, ak dochádza pamäť |
| `--driver-memory 4g` | pamäť JVM drivera |
| `--reader ranges` | fallback bez Hadoopu (Windows): Python workery čítajú byte-rozsahy lokálneho súboru |
| `--partitions N` | počet rozsahov (len `--reader ranges`) |

Premenné prostredia: `VINF_DATA` (základný priečinok dát, aj `hdfs://...`), `VINF_DUMP` (cesta k dumpu).

```bash
VINF_DATA=/cesta/k/data spark-submit --py-files wiki_page.py,matching.py,extractor.py spark_jobs/wiki_extractor.py
```

Výstup: `data/wiki_drivers.jsonl`, `data/spark/wiki_extract_stats.json`.

## 4. Join MSM × Wikipedia → `data/joined_drivers.jsonl`

Vyžaduje `data/drivers.jsonl` a `data/wiki_drivers.jsonl`.

```bash
python spark_jobs/join_drivers.py
spark-submit spark_jobs/join_drivers.py
python spark_jobs/join_drivers.py --driver-memory 8g
python spark_jobs/join_drivers.py --writer python       # fallback bez Hadoopu (Windows)
```

| prepínač | význam |
|---|---|
| `--links cesta` | súbor s prepojeniami (default `data/join_links.jsonl`) |
| `--stats cesta` | štatistiky (default `data/spark/join_stats.json`) |
| `--writer python` | fallback bez Hadoopu |
| `--driver-memory 8g` | pamäť JVM drivera |

Výstup: `data/joined_drivers.jsonl` (jeden riadok = jeden MSM jazdec a/alebo jedna wiki stránka),
`data/join_links.jsonl`, `data/spark/join_stats.json`.

## 5. Vlastný index a vyhľadávanie

V projekte sú dva vlastné indexery (stdlib, bez IR knižníc) s rovnakým formátom indexu
(`docs.jsonl`, `postings.jsonl`, `meta.json`; každé pole má vlastný invertovaný index):

| indexer | vstup | vyhľadávanie |
|---|---|---|
| `indexer_old.py` (1. odovzdanie) | `data/drivers.jsonl` (len MSM, nespojené dáta) | `searcher.py` |
| `indexer.py` (spojené dáta) | `data/joined_drivers.jsonl` | PyLucene (`pylucene_searcher.py`, sekcia 6) |

`searcher.py` funguje s indexom z `indexer_old.py`. Vyhľadávanie nad spojenými dátami je cez PyLucene.
Predvolené výstupné priečinky sú rôzne (`data/index_old` a `data/index`).

### 5a. `indexer_old.py` + `searcher.py` (MSM dáta)

```bash
python indexer_old.py --drivers data/drivers.jsonl --out data/index_old
```

Polia dokumentu (1 dokument = 1 jazdec): `name`, `full_name`, `nationality`, `teams`, `series`, `seasons`, `tagline`,
`last_race`, `bio`, `gender`. Váhy polí sa ukladajú do `meta.json` a aplikujú sa pri vyhľadávaní.

```bash
python searcher.py "ferrari monaco" --index data/index_old
python searcher.py "ferrari AND monaco" --index data/index_old
python searcher.py "french AND lourdes OR greek" --index data/index_old
python searcher.py "female OR italian" --index data/index_old
python searcher.py "name:hill bio:monaco" --index data/index_old
python searcher.py "ferrari" --method cosine --top 5 --json --index data/index_old
python searcher.py --index data/index_old                # interaktívny režim (prázdny riadok = koniec)
```

Prepínače: `--index` (default `data/index_old`), `--method cosine|smooth|both` (default `both`), `--top N`,
`--all` (všetky slová musia sedieť, bez AND/OR v dotaze), `--json`.

Syntax dotazu:

| syntax | význam |
|---|---|
| `ferrari monaco` | voľný text vo všetkých poliach (soft OR, skóre × pokrytie dotazu) |
| `a AND b`, `a OR b` | booleovské operátory, **len veľkými písmenami**; AND viaže silnejšie ako OR, bez zátvoriek |
| `name:hill`, `bio:monaco` | hľadanie v jednom poli (`name`, `fullname`, `nationality`, `teams`/`team`, `series`, `seasons`, `tagline`, `lastrace`, `bio`, `gender`) |

Range dotazy, frázy ani filtre (`wins>20`, `team:`...) tento searcher nepodporuje; frázy a range dotazy sú v PyLucene.

### 5b. `indexer.py` (spojené dáta)

```bash
python indexer.py --joined data/joined_drivers.jsonl --out data/index
```

Jeden záznam spojeného súboru = jeden dokument; polia: `name`, `nationality`, `teams`, `series`, `seasons`,
`tagline`, `gender`, `discipline`, `born_place`, `titles`, `died_place`, `bio`, `lead`, `awards`, `relatives`,
`categories`, `co_drivers`. Pre tento index nie je samostatný vyhľadávač; `pylucene_indexer.py` z `indexer.py`
preberá len definíciu polí (`FIELDS`, `fields_of`, `meta_of`), takže na spustenie PyLucene tento krok nie je nutný.

## 6. PyLucene (Docker)

PyLucene sa buildí v Docker image (Ubuntu 24.04, Java 21, PyLucene 10.0.0 – build trvá dlhšie).

```bash
docker build -t pylucene .
docker run -it --rm -v "${PWD}:/work" pylucene bash     # Linux/macOS: -v "$PWD:/work"
```

Všetky ďalšie príkazy sa spúšťajú **vnútri kontajnera** (`/work` = koreň projektu):

```bash
python pylucene_indexer.py --joined data/joined_drivers.jsonl --out data/index_lucene
python pylucene_searcher.py "ferrari monaco"
python pylucene_searcher.py                              # interaktívny režim
```

Voliteľné prepínače vyhľadávača: `--index data/index_lucene`, `--top N`.

### Príklady dotazov (Lucene syntax)

```text
ferrari monaco                                soft OR (predvolený operátor)
ferrari AND monaco                            všetky slová
female AND british
ferrari OR maserati
senna OR prost OR lauda
(female AND american) OR (female AND italian) zátvorky sú nutné pri kombinácii AND + OR
(ferrari OR maserati) AND italian
"red bull"                                    fráza (slová vedľa seba v rovnakom poli)
"formula one" AND italian
hamliton~                                     fuzzy (editačná vzdialenosť ≤ 2), alebo hamliton~1
born_year:[1950 TO 1960]                      rozsah nad rokom narodenia (hranice vrátane)
ferrari AND born_year:[1930 TO 1939]
f1.wins:[21 TO *]                             rozsah nad číselnou štatistikou (s__<séria>__<štatistika>)
championships:[1 TO *] italian                súčty z wiki: fastest_laps, championships, top_tens
```

Poznámka: operátory `AND` / `OR` musia byť veľkými písmenami; diakritika sa pri indexovaní aj dotazovaní odstraňuje.

## Poznámky

- Poradie krokov je dôležité: `drivers.jsonl` → `wiki_drivers.jsonl` → `joined_drivers.jsonl` → indexy (`indexer_old.py` potrebuje len `drivers.jsonl`).
- Všetky cesty v Spark jobách sú relatívne ku koreňu projektu, nie k aktuálnemu adresáru.
- Štatistiky každého kroku sú v `data/extract_stats.json`, `data/spark/*.json`.

## Verzie odovzdania: git a zip

- **Git verzia** obsahuje stiahnuté HTML stránky jazdcov (`data/html/`) a hotové indexy, takže sa dá **rovno
  vyhľadávať** (kroky 5 a 6, bez indexovania). Crawler (krok 1) netreba spúšťať. Ak chceš dáta zostaviť od začiatku,
  začni **extrakciou** (krok 2), potom wiki extrakcia (krok 3), join (krok 4) a indexovanie.
  Wikipedia dump (`enwiki-latest-pages-articles.xml`) v repozitári nie je a treba ho stiahnuť samostatne (pozri krok 3).
- **Zip verzia** obsahuje už hotové `data/drivers.jsonl` a `data/wiki_drivers.jsonl`, ktoré treba už len spojiť.
  Pri zip kóde stačí postupovať **od joinu** (krok 4); crawler, extrakcia HTML ani extrakcia Wikipédie sa nespúšťajú.
  Zip obsahuje aj hotové indexy, takže sa dá **rovno vyhľadávať**.

Zostavenie dát z git verzie od začiatku (od extrakcie):

```bash
pip install -r requirements.txt
python extractor.py                                  # alebo: python spark_jobs/html_extractor.py
python indexer_old.py --drivers data/drivers.jsonl --out data/index_old
python searcher.py "ferrari monaco" --index data/index_old
```

Rovno vyhľadávanie nad hotovými indexmi (git aj zip verzia; PyLucene index vyžaduje Docker, pozri krok 6):

```bash
python searcher.py "ferrari monaco" --index data/index_old
# v Docker kontajneri:
python pylucene_searcher.py "ferrari AND monaco"
```

Ak by sa indexy mali prebudovať (alebo ak sa zmenia dáta), spusti najprv join (krok 4) a potom indexery (kroky 5 a 6).