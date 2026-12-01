"""
Custom indexer over drivers.jsonl (Motor Sport Magazine only, NOT joined). Full-text only, stdlib only.
The same index format as indexer.py (which indexes joined_drivers.jsonl), so searcher.py works the same way.

    python3 indexer_old.py --drivers data/drivers.jsonl --out data/index_old

One driver = one document. Every field has its OWN inverted index (own df, own idf, own vector lengths):
  postings.jsonl  {"f": field, "t": term, "p": [[doc_id, tf], ...]}
  docs.jsonl      metadata for display + norms {field: vector length} + max_tf {field: max tf}
  meta.json       N, field weights, stopword usage
idf_classic = log10(N / df), idf_smooth = log10(1 + N / df) are computed from df when the searcher loads the index.
Field weights are stored in meta.json and applied at search time only.
"""
import argparse
import json
import math
import os
import sys
from collections import Counter, defaultdict

from tokenizer import tokenize

# field -> weight (document score = sum of weight * score in the field)
FIELDS = {
    "name": 5.0, "full_name": 1.0, "nationality": 3.0, "teams": 2.0, "series": 2.0,
    "seasons": 2.0, "tagline": 2.0, "last_race": 1.0, "bio": 1.0, "gender": 2.0,
}
# gender is only a code in the data; synonyms make "female" / "women" findable
GENDER_TEXT = {"male": "male man men", "female": "female woman women"}


def read_jsonl(path):
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def fields_of(drv):
    """Driver record (drivers.jsonl) -> {field: text}."""
    return {
        "name": drv.get("name") or "",
        "full_name": drv.get("full_name") or "",
        "nationality": drv.get("nationality") or "",
        "teams": " ".join(drv.get("teams") or []),
        "series": " ".join((drv.get("series_names") or {}).values()),
        "seasons": " ".join(drv.get("seasons") or []),
        "tagline": drv.get("tagline") or "",
        "last_race": drv.get("last_race_name") or "",
        "bio": drv.get("bio") or "",
        "gender": GENDER_TEXT.get((drv.get("gender") or "").lower(), ""),
    }


def meta_of(drv):
    """What the searcher shows (stored, not searched)."""
    return {"driver_id": drv["driver_id"], "name": drv.get("name") or "",
            "nationality": drv.get("nationality") or "", "born_date": drv.get("born_date") or "",
            "url": drv.get("url") or ""}


def main():
    ap = argparse.ArgumentParser(description="Custom indexer over drivers.jsonl (per-field inverted index)")
    ap.add_argument("--drivers", default="data/drivers.jsonl")
    ap.add_argument("--out", default="data/index_old")
    args = ap.parse_args()

    metas, counters = [], []
    for drv in read_jsonl(args.drivers):
        metas.append(meta_of(drv))
        counters.append({f: c for f, t in fields_of(drv).items() if (c := Counter(tokenize(t)))})
    n = len(metas)
    if not n:
        sys.exit("No documents to index.")

    postings = {f: defaultdict(list) for f in FIELDS}            # field -> term -> [(doc_id, tf)]
    for d, fields in enumerate(counters):
        for f, c in fields.items():
            for term, tf in c.items():
                postings[f][term].append((d, tf))

    norm_sq = [defaultdict(float) for _ in range(n)]              # cosine vector length per document and field
    for f, post in postings.items():
        for plist in post.values():
            idf = math.log10(n / len(plist))
            for d, tf in plist:
                norm_sq[d][f] += ((1 + math.log10(tf)) * idf) ** 2

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "docs.jsonl"), "w", encoding="utf-8") as out:
        for d, meta in enumerate(metas):
            meta["norms"] = {f: math.sqrt(norm_sq[d][f]) for f in counters[d]}
            meta["max_tf"] = {f: max(c.values()) for f, c in counters[d].items()}
            out.write(json.dumps(meta, ensure_ascii=False) + "\n")
    with open(os.path.join(args.out, "postings.jsonl"), "w", encoding="utf-8") as out:
        for f, post in postings.items():
            for term in sorted(post):
                out.write(json.dumps({"f": f, "t": term, "p": post[term]}) + "\n")
    with open(os.path.join(args.out, "meta.json"), "w") as out:
        json.dump({"N": n, "field_weights": FIELDS, "stopwords": True}, out, indent=2)
    print(f"{n} documents, {sum(len(p) for p in postings.values())} (field, term) pairs -> {args.out}")


if __name__ == "__main__":
    main()