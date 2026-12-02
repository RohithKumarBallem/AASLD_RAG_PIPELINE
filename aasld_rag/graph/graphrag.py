"""GraphRAG over guideline chunks.

Indexing: extract medical entities from every chunk, link entities that co-occur in
a chunk (edge weight = number of shared chunks), detect communities on the entity
graph, and summarise each community extractively.

Querying has two modes, mirroring the GraphRAG idea:
* local  - entities in the question seed an expansion over the graph; chunks that
           mention the seeds and their strongest neighbours are returned.
* global - communities that contain the seeds supply a high-level summary that is
           handed to the generator as extra context.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from typing import Iterable

import networkx as nx
from networkx.algorithms import community as nx_comm

from ..models import Chunk

# canonical entity -> surface forms (matched case-insensitively on word boundaries)
LEXICON: dict[str, list[str]] = {
    "cirrhosis": ["cirrhosis", "cirrhotic"],
    "hepatocellular carcinoma": ["hepatocellular carcinoma", "hcc"],
    "hepatic encephalopathy": ["hepatic encephalopathy", "he"],
    "ascites": ["ascites", "ascitic"],
    "portal hypertension": ["portal hypertension", "hvpg"],
    "varices": ["varices", "variceal", "esophageal varices", "gastroesophageal varices"],
    "hepatitis b": ["hepatitis b", "hbv", "hbsag"],
    "hepatitis c": ["hepatitis c", "hcv"],
    "hepatitis d": ["hepatitis d", "hdv"],
    "masld": ["masld", "metabolic dysfunction-associated steatotic liver disease", "nafld",
              "nonalcoholic fatty liver disease"],
    "masH": ["mash", "nash", "steatohepatitis"],
    "steatosis": ["steatosis", "steatotic", "fatty liver", "hepatic steatosis"],
    "fibrosis": ["fibrosis", "fibrotic", "hepatic fibrosis", "advanced fibrosis"],
    "alcohol-associated liver disease": ["alcohol-associated liver disease", "alcoholic liver disease", "ald",
                                         "alcohol-associated hepatitis", "alcoholic hepatitis"],
    "autoimmune hepatitis": ["autoimmune hepatitis", "aih"],
    "primary biliary cholangitis": ["primary biliary cholangitis", "pbc", "primary biliary cirrhosis"],
    "primary sclerosing cholangitis": ["primary sclerosing cholangitis", "psc"],
    "wilson disease": ["wilson disease", "wilson's disease"],
    "hemochromatosis": ["hemochromatosis"],
    "acute liver failure": ["acute liver failure", "alf"],
    "acute-on-chronic liver failure": ["acute-on-chronic liver failure", "aclf"],
    "liver transplantation": ["liver transplantation", "liver transplant", "transplant evaluation"],
    "tips": ["tips", "transjugular intrahepatic portosystemic shunt"],
    "spontaneous bacterial peritonitis": ["spontaneous bacterial peritonitis", "sbp"],
    "hepatorenal syndrome": ["hepatorenal syndrome", "hrs", "hrs-aki"],
    "paracentesis": ["paracentesis"],
    "albumin": ["albumin"],
    "lactulose": ["lactulose"],
    "rifaximin": ["rifaximin"],
    "beta blockers": ["beta blocker", "beta blockers", "carvedilol", "propranolol", "nadolol"],
    "terlipressin": ["terlipressin"],
    "antiviral therapy": ["antiviral therapy", "tenofovir", "entecavir", "direct-acting antiviral", "daa", "daas"],
    "vaccination": ["vaccination", "vaccine", "vaccines"],
    "elastography": ["elastography", "vibration-controlled transient elastography", "vcte", "fibroscan"],
    "liver biopsy": ["liver biopsy", "biopsy"],
    "fib-4": ["fib-4", "fib4"],
    "elf test": ["elf", "enhanced liver fibrosis"],
    "alt": ["alt", "alanine aminotransferase"],
    "ast": ["ast", "aspartate aminotransferase"],
    "bilirubin": ["bilirubin"],
    "inr": ["inr", "international normalized ratio"],
    "meld": ["meld", "meld-na", "model for end-stage liver disease"],
    "child-pugh": ["child-pugh", "child-turcotte-pugh"],
    "ultrasound": ["ultrasound", "ultrasonography"],
    "mri": ["mri", "magnetic resonance"],
    "ct": ["computed tomography"],
    "alpha-fetoprotein": ["alpha-fetoprotein", "afp"],
    "surveillance": ["surveillance", "screening"],
    "pregnancy": ["pregnancy", "pregnant"],
    "pediatric": ["pediatric", "children", "adolescent"],
    "diabetes": ["diabetes", "type 2 diabetes", "t2dm"],
    "obesity": ["obesity", "bariatric"],
    "hyponatremia": ["hyponatremia"],
    "gastrointestinal bleeding": ["gastrointestinal bleeding", "variceal bleeding", "gi bleeding"],
    "immunosuppression": ["immunosuppression", "immunosuppressive", "corticosteroids", "prednisone"],
}
LEXICON["mash"] = LEXICON.pop("masH")

def _build_matchers() -> tuple[re.Pattern, re.Pattern, dict[str, str], dict[str, str]]:
    # Short forms (<= 4 chars: HE, ALT, HCC, ...) only match in upper case so that
    # ordinary words ("he", "alt") are not mistaken for entities. One combined regex per
    # kind keeps extraction fast over tens of thousands of chunks.
    long_map: dict[str, str] = {}
    short_map: dict[str, str] = {}
    for canon, forms in LEXICON.items():
        for f in forms:
            (long_map if len(f) > 4 else short_map)[f.lower() if len(f) > 4 else f.upper()] = canon
    alt = lambda keys: "|".join(re.escape(k) for k in sorted(keys, key=len, reverse=True))
    long_re = re.compile(r"(?<![\w-])(?:" + alt(long_map) + r")(?![\w-])", re.I)
    short_re = re.compile(r"(?<![\w-])(" + alt(short_map) + r")s?(?![\w-])")
    return long_re, short_re, long_map, short_map


_LONG_RE, _SHORT_RE, _LONG_MAP, _SHORT_MAP = _build_matchers()

_SENT = re.compile(r"(?<=[.!?])\s+")
_WORD = re.compile(r"[a-z0-9]+")


def extract_entities(text: str) -> list[str]:
    """Canonical entities mentioned in ``text`` (deduplicated, in order of first mention)."""
    found: dict[str, None] = {}
    hits = [(m.start(), _LONG_MAP[m.group(0).lower()]) for m in _LONG_RE.finditer(text)]
    hits += [(m.start(), _SHORT_MAP[m.group(1)]) for m in _SHORT_RE.finditer(text)]
    for _, canon in sorted(hits):
        found[canon] = None
    return list(found)


class GraphIndex:
    def __init__(self, min_edge_weight: int = 2):
        self.min_edge_weight = min_edge_weight
        self.graph: nx.Graph = nx.Graph()
        self.entity_chunks: dict[str, set[str]] = defaultdict(set)
        self.chunk_entities: dict[str, list[str]] = {}
        self.communities: list[dict] = []
        self._node_community: dict[str, int] = {}

    # ---- build ---------------------------------------------------------
    @classmethod
    def build(cls, chunks: Iterable[Chunk], min_edge_weight: int = 2) -> "GraphIndex":
        g = cls(min_edge_weight)
        texts: dict[str, str] = {}
        pair_w: Counter = Counter()
        for c in chunks:
            ents = extract_entities(c.embedding_text)
            if not ents:
                continue
            g.chunk_entities[c.chunk_id] = ents
            texts[c.chunk_id] = c.text
            for e in ents:
                g.entity_chunks[e].add(c.chunk_id)
            for i, a in enumerate(ents):
                for b in ents[i + 1 :]:
                    pair_w[(a, b) if a < b else (b, a)] += 1
        for e, ids in g.entity_chunks.items():
            g.graph.add_node(e, mentions=len(ids))
        for (a, b), w in pair_w.items():
            if w >= min_edge_weight:
                g.graph.add_edge(a, b, weight=w)
        g._detect_communities(texts)
        return g

    def _detect_communities(self, texts: dict[str, str]) -> None:
        self.communities, self._node_community = [], {}
        g = self.graph
        if g.number_of_edges() == 0:
            groups = [{n} for n in g.nodes]
        else:
            groups = [set(s) for s in nx_comm.greedy_modularity_communities(g, weight="weight")]
        for cid, members in enumerate(sorted(groups, key=lambda s: (-len(s), sorted(s)))):
            members_sorted = sorted(members, key=lambda n: (-g.degree(n, weight="weight"), n))
            chunk_ids = set().union(*(self.entity_chunks[m] for m in members))
            # representative chunk: covers the most community entities
            best, best_n = None, -1
            for ch in chunk_ids:
                n = len(set(self.chunk_entities.get(ch, [])) & members)
                if n > best_n or (n == best_n and best is not None and ch < best):
                    best, best_n = ch, n
            summary = ""
            if best:
                summary = " ".join(_SENT.split(texts[best])[:2])[:500]
            self.communities.append(
                {
                    "id": cid,
                    "entities": members_sorted,
                    "size": len(members),
                    "n_chunks": len(chunk_ids),
                    "representative_chunk": best,
                    "summary": summary,
                }
            )
            for m in members:
                self._node_community[m] = cid

    # ---- query ---------------------------------------------------------
    def seeds(self, query: str) -> list[str]:
        return [e for e in extract_entities(query) if e in self.graph]

    def neighbors(self, entity: str, limit: int = 10) -> list[tuple[str, int]]:
        if entity not in self.graph:
            return []
        nb = [(n, int(d["weight"])) for n, d in self.graph[entity].items()]
        return sorted(nb, key=lambda x: (-x[1], x[0]))[:limit]

    def search(self, query: str, k: int = 20, expand: int = 5) -> list[tuple[str, float]]:
        """Local search: chunks scored by seed entities and their strongest neighbours."""
        seeds = self.seeds(query)
        if not seeds:
            return []
        weights: dict[str, float] = {s: 1.0 for s in seeds}
        for s in seeds:
            nbrs = self.neighbors(s, expand)
            top = nbrs[0][1] if nbrs else 1
            for n, w in nbrs:
                weights[n] = max(weights.get(n, 0.0), 0.5 * w / top)
        scores: dict[str, float] = defaultdict(float)
        for ent, w in weights.items():
            # rarer entities are more informative
            idf = 1.0 / (1.0 + len(self.entity_chunks[ent]) ** 0.5 / 10)
            for ch in self.entity_chunks[ent]:
                scores[ch] += w * idf
        # chunks mentioning several seeds get a clear boost
        for ch in list(scores):
            overlap = len(set(self.chunk_entities.get(ch, [])) & set(seeds))
            scores[ch] *= 1 + overlap
        return sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))[:k]

    def community_context(self, query: str, limit: int = 2) -> list[dict]:
        """Global search: summaries of the communities the question's entities belong to."""
        counts = Counter(self._node_community[s] for s in self.seeds(query))
        return [self.communities[cid] for cid, _ in counts.most_common(limit)]

    # ---- persistence ---------------------------------------------------
    def to_json(self) -> str:
        return json.dumps(
            {
                "min_edge_weight": self.min_edge_weight,
                "nodes": {n: d["mentions"] for n, d in self.graph.nodes(data=True)},
                "edges": [[a, b, d["weight"]] for a, b, d in self.graph.edges(data=True)],
                "chunk_entities": self.chunk_entities,
                "communities": self.communities,
            }
        )

    @classmethod
    def from_json(cls, payload: str) -> "GraphIndex":
        d = json.loads(payload)
        g = cls(d["min_edge_weight"])
        for n, m in d["nodes"].items():
            g.graph.add_node(n, mentions=m)
        for a, b, w in d["edges"]:
            g.graph.add_edge(a, b, weight=w)
        g.chunk_entities = {k: list(v) for k, v in d["chunk_entities"].items()}
        for ch, ents in g.chunk_entities.items():
            for e in ents:
                g.entity_chunks[e].add(ch)
        g.communities = d["communities"]
        g._node_community = {e: c["id"] for c in g.communities for e in c["entities"]}
        return g
