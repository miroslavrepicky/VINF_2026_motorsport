"""
Search over the index built by indexer_old.py (the whole index is loaded into memory). Stdlib only.

    python3 searcher.py "ferrari monaco" --index data/index_old
    python3 searcher.py "french AND lourdes OR greek" --index data/index_old
    python3 searcher.py "name:hill bio:monaco" --index data/index_old
    python3 searcher.py --index data/index_old                    (interactive mode)

By default the results of BOTH ranking methods are printed for a query (--method cosine|smooth|both).

Query syntax:
  ferrari monaco       free text: searched in ALL fields, score = sum of field_weight * score_in_field.
                       A match of at least one word is enough (soft "or"); the score is multiplied by the
                       query coverage = (number of query words the document hit) / (number of query words)
  french AND lourdes   operators AND / OR (UPPERCASE only): a document must satisfy at least one
  french OR greek      group separated by OR, and all words in a group must match (AND, space = AND).
  french AND lourdes OR greek AND athens      AND binds tighter than OR; there are no parentheses.
                       With AND/OR the coverage is not applied, the score is just the sum over fields.
  name:hill            search in a single field only (name, fullname, nationality, teams, series, seasons,
                       tagline, lastrace, bio, gender); name:"graham hill"
There are no range queries, phrases or filters.

Ranking methods (both use the IDF from df in the given field, no probabilistic IDF).
Score of field f of document d for query q:
  cosine : w(t,d) = (1 + log10 tf) * idf_classic,  idf_classic = log10(N / df)
           score_f = sum_t w(t,q) * w(t,d) / (|q_f| * |d_f|)
  smooth : score_f = sum_t (0.5 + 0.5 * tf / max_tf_f(d)) * idf_smooth(t),  idf_smooth = log10(1 + N / df)
Final score = sum_f weight_f * score_f. df = length of the posting list, idf is computed when a term is scored.
"""
import argparse
import json
import math
import os
import re
from collections import Counter, defaultdict

from tokenizer import tokenize

# query field name -> index field name
FIELD_ALIAS = {"name": "name", "fullname": "full_name", "nationality": "nationality", "teams": "teams",
               "team": "teams", "series": "series", "seasons": "seasons", "tagline": "tagline",
               "lastrace": "last_race", "bio": "bio", "gender": "gender"}
# tokenizer of the query: operators, field:value, "phrases" (just words, no phrase search), plain words
ITEM_RE = re.compile(
    r'(?P<op>\b(?:AND|OR)\b)'
    rf'|(?P<field>\b(?:{"|".join(FIELD_ALIAS)})):(?:"(?P<fq>[^"]+)"|(?P<fw>\S+))'
    r'|"(?P<phrase>[^"]+)"|(?P<word>\S+)', re.IGNORECASE)


def read_jsonl(path):
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def parse_query(query):
    """
    Return (groups, has_operators). A group = list of terms ("*", term) (searched in all fields) or (field, term)
    (searched only in that field). Groups are separated by OR, AND applies inside a group.
    Without AND/OR operators (uppercase) there is a single group and the mode is 'soft'.
    """
    groups, cur, has_ops = [], [], False
    for m in ITEM_RE.finditer(query):
        if m.group("op") and m.group("op") in ("AND", "OR"):           # operators only in uppercase
            has_ops = True
            if m.group("op") == "OR":
                groups.append(cur)
                cur = []
        elif m.group("field"):
            field = FIELD_ALIAS[m.group("field").lower()]
            cur += [(field, t) for t in tokenize(m.group("fq") or m.group("fw"))]
        else:
            cur += [("*", t) for t in tokenize(m.group("phrase") or m.group("word") or m.group("op"))]
    groups.append(cur)
    return [list(dict.fromkeys(g)) for g in groups if g], has_ops


class Index:
    """In-memory index: documents + per-field postings."""

    def __init__(self, path):
        with open(os.path.join(path, "meta.json"), encoding="utf-8") as f:
            meta = json.load(f)
        self.N = meta["N"]
        self.weights = meta["field_weights"]
        self.docs = list(read_jsonl(os.path.join(path, "docs.jsonl")))
        self.postings = {f: {} for f in self.weights}                # field -> term -> [[doc_id, tf], ...]
        for r in read_jsonl(os.path.join(path, "postings.jsonl")):
            self.postings[r["f"]][r["t"]] = r["p"]

    def idf(self, field, term, method):
        df = len(self.postings[field][term])
        return math.log10(self.N / df) if method == "cosine" else math.log10(1 + self.N / df)

    def score_field(self, field, terms, method):
        """{doc_id: score} for one field; terms is a Counter(term -> tf in the query)."""
        post = self.postings[field]
        known = {t: c for t, c in terms.items() if t in post}
        scores = defaultdict(float)
        if not known:
            return scores
        if method == "cosine":
            q_w = {t: (1 + math.log10(c)) * self.idf(field, t, method) for t, c in known.items()}
            q_norm = math.sqrt(sum(w * w for w in q_w.values()))
            if q_norm == 0:
                return scores
            for t, wq in q_w.items():
                idf = self.idf(field, t, method)
                for d, tf in post[t]:
                    scores[d] += wq * (1 + math.log10(tf)) * idf
            for d in list(scores):
                denom = q_norm * self.docs[d]["norms"][field]
                scores[d] = scores[d] / denom if denom > 0 else 0.0
        elif method == "smooth":
            for t in known:
                idf = self.idf(field, t, method)
                for d, tf in post[t]:
                    scores[d] += (0.5 + 0.5 * tf / self.docs[d]["max_tf"][field]) * idf
        else:
            raise ValueError(f"unknown method: {method}")
        return scores

    def rank(self, units, method):
        """Weighted sum of the per-field scores. Terms ("*", t) go to all fields, (field, t) only to its own."""
        free = [t for fld, t in units if fld == "*"]
        by_field = defaultdict(list)
        for fld, t in units:
            if fld != "*":
                by_field[fld].append(t)
        total = defaultdict(float)
        for field, weight in self.weights.items():
            terms = free + by_field.get(field, [])
            if terms:
                for d, s in self.score_field(field, Counter(terms), method).items():
                    total[d] += weight * s
        return total

    def unit_docs(self, unit):
        """Documents in which the term matches (in any field, or in the given field)."""
        fld, t = unit
        fields = self.weights if fld == "*" else [fld]
        return {d for f_ in fields for d, _ in self.postings[f_].get(t, ())}

    def boolean_docs(self, groups):
        """Union of the groups; within each group the intersection (AND) of the term document lists."""
        out = set()
        for g in groups:
            sets = sorted((self.unit_docs(u) for u in g), key=len)
            out |= set.intersection(*sets) if sets else set()
        return out

    def search(self, query, method="cosine", top=10, require_all=False):
        """Return [(doc, score)]."""
        groups, has_ops = parse_query(query)
        units = list(dict.fromkeys(u for g in groups for u in g))
        if not units:
            return []
        raw = self.rank(units, method)
        if has_ops:
            # explicit AND/OR: documents are selected by boolean logic, the score is unchanged
            scores = {d: raw.get(d, 0.0) for d in self.boolean_docs(groups)}
        else:
            # soft mode: score * (matched query terms / all query terms)
            counts = Counter(d for u in units for d in self.unit_docs(u))
            scores = {d: raw.get(d, 0.0) * c / len(units) for d, c in counts.items()
                      if raw.get(d, 0.0) > 0 and (not require_all or c == len(units))}
        items = sorted(scores.items(), key=lambda x: (-x[1], self.docs[x[0]]["name"] or ""))
        return [(self.docs[d], s) for d, s in items[:top]]


def show(results, as_json=False):
    """Print the results as text or (with as_json) as one JSON object per line."""
    if not results:
        print("(no results)")
        return
    for rank, (doc, score) in enumerate(results, 1):
        if as_json:
            print(json.dumps({"rank": rank, "score": round(score, 6), "driver_id": doc["driver_id"],
                              "name": doc["name"], "nationality": doc["nationality"],
                              "born_date": doc["born_date"], "url": doc["url"]}, ensure_ascii=False))
            continue
        print(f"{rank:>2}. {score:8.4f}  {doc['name']}  [{doc['nationality'] or '?'}, {doc['born_date'] or '?'}]")
        print(f"{'':14}{doc['url']}")


def main():
    ap = argparse.ArgumentParser(description="Search the index built by indexer_old.py (per-field TF-IDF)")
    ap.add_argument("query", nargs="?", default=None, help="query; without it the interactive mode starts")
    ap.add_argument("--index", default="data/index_old", help="index folder created by indexer_old.py")
    ap.add_argument("--method", choices=["cosine", "smooth", "both"], default="both", help="ranking method")
    ap.add_argument("--top", type=int, default=10, help="number of results")
    ap.add_argument("--all", action="store_true",
                    help="a document must contain all query terms (without AND/OR in the query)")
    ap.add_argument("--json", action="store_true", help="print the results as JSON lines")
    args = ap.parse_args()

    idx = Index(args.index)
    methods = ["cosine", "smooth"] if args.method == "both" else [args.method]

    def run(query):
        for m in methods:
            print(f"--- {m} ---")
            show(idx.search(query, m, args.top, args.all), args.json)

    if args.query:
        run(args.query)
    else:
        print(f"Index: {idx.N} documents. Empty line = quit.")
        while True:
            try:
                q = input("> ").strip()
            except EOFError:
                break
            if not q:
                break
            run(q)


if __name__ == "__main__":
    main()