"""Verifie la formule du sujet (PR/PPR avec masse des puits) sans Spark.

Reimplemente 20 iterations en Python pur et compare a networkx.pagerank
(qui redistribue aussi les puits selon la personnalisation), a convergence
et a 20 iterations. Lancer : python tests/test_formule_python.py
"""
import networkx as nx

LIENS = [
    ("Nantes", "France"), ("Nantes", "Loire"), ("Nantes", "Rennes"),
    ("France", "Loire"), ("Loire", "Nantes"),
    ("Angers", "Loire"), ("Bretagne", "Loire"),
]
D = 0.85


def pagerank(liens, v, iterations=20):
    pages = sorted({p for l in liens for p in l})
    deg = {p: 0 for p in pages}
    for u, _ in liens:
        deg[u] += 1
    r = dict(v)
    for _ in range(iterations):
        recu = {p: 0.0 for p in pages}
        for u, w in liens:
            recu[w] += r[u] / deg[u]
        puits = sum(r[p] for p in pages if deg[p] == 0)
        r = {p: (1 - D) * v[p] + D * (recu[p] + v[p] * puits) for p in pages}
        assert abs(sum(r.values()) - 1) < 1e-12
    return r


pages = sorted({p for l in LIENS for p in l})
g = nx.DiGraph(LIENS)
cas = {
    "PR": {p: 1 / len(pages) for p in pages},
    "PPR": {p: 1.0 if p == "Nantes" else 0.0 for p in pages},
}
for nom, v in cas.items():
    ref = nx.pagerank(g, alpha=D, personalization=v, tol=1e-14, max_iter=10000)
    mon20 = pagerank(LIENS, v, 20)
    mon200 = pagerank(LIENS, v, 200)
    ecart200 = max(abs(mon200[p] - ref[p]) for p in pages)
    ecart20 = max(abs(mon20[p] - ref[p]) for p in pages)
    print(f"{nom}: ecart max a convergence = {ecart200:.2e} ; a 20 iterations = {ecart20:.2e}")
    assert ecart200 < 1e-9, f"{nom} : formule differente de networkx"
print("OK")
