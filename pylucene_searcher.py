"""
PyLucene search (full text, Lucene query syntax, BM25). Fields and weights = indexer.FIELDS (as query boosts).

    python3 pylucene_searcher.py "ferrari monaco"                    soft OR (default operator)
    python3 pylucene_searcher.py "ferrari AND monaco"                Boolean AND
    python3 pylucene_searcher.py "french AND lourdes OR greek"       Boolean AND / OR
    python3 pylucene_searcher.py '"red bull"'                        Phrase
    python3 pylucene_searcher.py "hamliton~"                         Fuzzy (edit distance <= 2; hamliton~1)
    python3 pylucene_searcher.py "ferrari born_year:[1950 TO 1960]"  Range on the birth year
    python3 pylucene_searcher.py                                     (interactive mode)
"""
import argparse

import lucene
from java.lang import Float
from java.nio.file import Paths
from java.util import HashMap
from org.apache.lucene.index import DirectoryReader
from org.apache.lucene.queryparser.classic import MultiFieldQueryParser, QueryParserBase
from org.apache.lucene.search import IndexSearcher
from org.apache.lucene.store import FSDirectory

from indexer import FIELDS
from pylucene_indexer import STORED, fold, make_analyzer
import re
from org.apache.lucene.document import IntPoint
from org.apache.lucene.search import BooleanClause, BooleanQuery, MatchAllDocsQuery
from pylucene_indexer import EXTRA_FIELDS

RANGE_RE = re.compile(r"([\w.\-]+):\[(\d+|\*) TO (\d+|\*)\]")

class LuceneIndex:
    def __init__(self, path):
        lucene.initVM()
        self.searcher = IndexSearcher(DirectoryReader.open(FSDirectory.open(Paths.get(path))))
        boosts = HashMap()
        for f, w in FIELDS.items():
            boosts.put(f, Float(w))
        self.parser = MultiFieldQueryParser(list(FIELDS), make_analyzer(), boosts)

    def search(self, query, top=10):
        """-> [(doc dict, score)]; a syntactically wrong query gives []."""
        rest, ranges = split_ranges(query)
        try:
            b = BooleanQuery.Builder()
            b.add(QueryParserBase.parse(self.parser, fold(rest)) if rest else MatchAllDocsQuery(),
                  BooleanClause.Occur.MUST)
            for f, lo, hi in ranges:
                b.add(IntPoint.newRangeQuery(f, lo, hi), BooleanClause.Occur.FILTER)
            q = b.build()
        except lucene.JavaError as e:
            print("bad query:", e.getJavaException().getMessage())
            return []
        stored = self.searcher.storedFields()
        return [({k: stored.document(h.doc).get("s_" + k) for k in STORED}, h.score)
                for h in self.searcher.search(q, top).scoreDocs]


def show(results):
    if not results:
        print("(no results)")
    for i, (d, s) in enumerate(results, 1):
        print(f"{i:>2}. {s:8.4f}  {d['name']}  [{d['nationality'] or '?'}, {d['born_date'] or '?'}]  <{d['source']}>")
        print(f"{'':14}{d['url']}")

def split_ranges(query):
    """'f1.wins:[21 TO *] italian' -> ('italian', [('s__f1__wins', 21, MAX)]); born_year stays with the parser."""
    ranges = []

    def take(m):
        f = m.group(1)
        if "." in f:                                   # f1.wins -> s__f1__wins
            sid, stat = f.rsplit(".", 1)
            f = f"s__{sid}__{stat}"
        if f not in EXTRA_FIELDS and not f.startswith("s__"):
            return m.group(0)
        lo = -2**31 if m.group(2) == "*" else int(m.group(2))
        hi = 2**31 - 1 if m.group(3) == "*" else int(m.group(3))
        ranges.append((f, lo, hi))
        return " "
    return RANGE_RE.sub(take, query).strip(), ranges


def main():
    ap = argparse.ArgumentParser(description="PyLucene search")
    ap.add_argument("query", nargs="?")
    ap.add_argument("--index", default="data/index_lucene")
    ap.add_argument("--top", type=int, default=10)
    args = ap.parse_args()
    idx = LuceneIndex(args.index)
    if args.query:
        show(idx.search(args.query, args.top))
        return
    print("PyLucene index. Empty line = quit.")
    while (q := input("> ").strip()):
        show(idx.search(q, args.top))


if __name__ == "__main__":
    main()
