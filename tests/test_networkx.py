
import networkx as nx

# Le même graphe que notre programme Spark
liens = [
    ("Nantes", "France"),
    ("Nantes", "Loire"),
    ("Nantes", "Rennes"),
    ("France", "Loire"),
    ("Loire", "Nantes"),
    ("Angers", "Loire"),
    ("Bretagne", "Loire")
]

graphe = nx.DiGraph()
graphe.add_edges_from(liens)

# PageRank classique
pr = nx.pagerank(
    graphe,
    alpha=0.85,
    tol=1e-12,
    max_iter=1000
)

# PageRank personnalisé
personnalisation = {
    page: 1.0 if page == "Nantes" else 0.0
    for page in graphe.nodes()
}

ppr = nx.pagerank(
    graphe,
    alpha=0.85,
    personalization=personnalisation,
    tol=1e-12,
    max_iter=1000
)

print("=== PAGERANK NETWORKX ===")
for page, score in sorted(
    pr.items(), key=lambda x: -x[1]
):
    print(f"{page}: {score:.6f}")

print("\n=== PPR NETWORKX ===")
for page, score in sorted(
    ppr.items(), key=lambda x: -x[1]
):
    print(f"{page}: {score:.6f}")
