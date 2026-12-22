"""Construit rapport/rapport.html (a imprimer en PDF avec Edge). Lancer depuis la racine du projet."""
import re, html, json, pathlib

R = pathlib.Path("rapport")

def inline(t):
    t = html.escape(t, quote=False)
    t = re.sub(r"`([^`]+)`", r"<code>\1</code>", t)
    t = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", t)
    return re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)", r"<i>\1</i>", t)

def md(text):   # mini-conversion : titres, listes, tableaux, blocs de code
    out, L, i = [], text.splitlines(), 0
    while i < len(L):
        l = L[i]
        if l.startswith("```"):
            j = i + 1
            while not L[j].startswith("```"): j += 1
            out.append("<pre>" + html.escape("\n".join(L[i+1:j])) + "</pre>"); i = j
        elif l.startswith("|"):
            rows = []
            while i < len(L) and L[i].startswith("|"):
                c = [x.strip() for x in L[i].strip("|").split("|")]
                if not all(re.fullmatch(r":?-+:?", x) for x in c): rows.append(c)
                i += 1
            i -= 1
            out.append("<table>" + "".join(
                "<tr>" + "".join(f"<{t}>{inline(x)}</{t}>" for x in r) + "</tr>"
                for k, r in enumerate(rows) for t in ["th" if k == 0 else "td"]) + "</table>")
        elif l.startswith("#"):
            n = len(l) - len(l.lstrip("#")); out.append(f"<h{n}>{inline(l[n:].strip())}</h{n}>")
        elif re.match(r"\s*(-|\d+\.) ", l):
            out.append("<p class='li'>• " + inline(re.sub(r"^\s*(-|\d+\.) ", "", l)) + "</p>")
        elif l.strip():
            out.append("<p>" + inline(l.strip()) + "</p>")
        i += 1
    return "\n".join(out)

def img(nom, titre, h=62):
    return f"<figure><img src='captures/{nom}' style='max-height:{h}mm'><figcaption>{titre}</figcaption></figure>"

def extrait(titre, texte):
    return f"<figure><pre>{html.escape(texte)}</pre><figcaption>{titre}</figcaption></figure>"

def lignes(nom):
    return (R / "captures" / nom).read_text(encoding="utf-8", errors="replace").splitlines()

def bloc(nom, motif, n):
    L = lignes(nom); i = next(k for k, l in enumerate(L) if motif in l)
    return "\n".join(L[i:i+n])

console = lignes("p4_console_sortie.txt")
i = next(k for k, l in enumerate(console) if "complete  (" in l)
lots = [k for k in range(i, len(console)) if console[k].startswith("Batch:")][:2]
micro = "\n".join("\n".join(console[k:k+10]) for k in lots)

def sortie_nb(nom):
    nb = json.load(open(f"notebooks/{nom}.ipynb", encoding="utf-8"))
    for c in nb["cells"]:
        for o in c.get("outputs", []):
            t = "".join(o.get("text", []))
            if "|cas" in t:
                return t[t.index("+"):].strip()
    raise SystemExit("liste des cas introuvable")

captures = {
    1: img("p1_spark_master_ui.png", "Spark Master UI : deux workers actifs"),
    2: img("p2_dag_job.png", "Partie 2 : DAG", 55) + img("p2_stages.png", "Partie 2 : stages", 45),
    3: img("p3_dag_stage.png", "Partie 3 : DAG d'un stage", 50) + img("p3_stages.png", "Partie 3 : stages", 40)
       + img("p3_explain_jointure.png", "Partie 3 : explain(True) de la jointure", 75),
    4: img("p4_retard.png", "Événements à l'heure et en retard, retard maximal", 40) + extrait("Sink console, mode complete : deux micro-batches successifs (extrait)", micro),
    5: extrait("mc ls --recursive local/lake/ (extrait)", "\n".join(
            re.sub(r"-[0-9a-f]{8}-[0-9a-f-]+", "-…", re.sub(r"^\[.*?\]\s+", "", l))
            for l in lignes("p5_mc_ls_lake.txt") if "STANDARD" in l and any(x in l for x in
            ("bronze/", "city=Agadir", "_delta_log/00000000000000000000.json", "aretes/part-00000"))))
       + img("p5_history.png", "DESCRIBE HISTORY de la table Gold", 50)
       + img("p5_reprise.png", "Reprise après arrêt : comptage avant et après", 48)
       + extrait("Reprise sans perte : Bronze comparé à Silver", "\n".join(lignes("p5_sans_perte.txt")))
       + extrait("Checkpoint Spark et kafka-consumer-groups.sh --describe", "\n".join(lignes("p5_offsets_kafka_vs_checkpoint.txt"))),
    6: img("p6_graphe_cas.png", "Sous-graphes suspects : téléphone partagé, boucles, compte collecteur", 70)
       + img("p6_motif.png", "Motif GraphFrames : téléphone partagé", 24)
       + extrait("GraphX : composantes, comparaison des degrés et PageRank", bloc("p6_graphx_sortie.txt", "=== Composantes connexes", 60))
       + extrait("Motif GraphFrames et liste des cas suspects (sortie du notebook)", sortie_nb("partie6_graphframes"))
       + extrait("Exports Parquet (dossiers dans le lac)", "\n".join(lignes("p6_exports_parquet.txt"))),
}

corps = ["<h1>SahlPay : plateforme Big Data pour un portefeuille mobile</h1>",
         "<p>Écosystème Big Data 2, EMSI 5e année, 2026–2027. Mohamed Benheddane (Parties 1 à 3) et Zineb Baqloul (Parties 4 à 6). "
         "Dépôt : github.com/BENHEDDANEMed/SahlPay</p>"]
for n in range(1, 7):
    t = (R / f"partie{n}_theorie.md").read_text(encoding="utf-8")
    corps.append(md(t) + captures[n])

css = """@page{size:A4;margin:11mm}
body{font:8.6pt/1.25 Calibri,Arial,sans-serif;margin:0}
h1{font-size:13pt;color:#1f3a93;margin:6px 0 4px;border-bottom:1px solid #1f3a93}
h2{font-size:10pt;margin:5px 0 2px}p{margin:2px 0}.li{margin-left:10px}
table{border-collapse:collapse;margin:3px 0;font-size:8pt}td,th{border:1px solid #999;padding:0 4px}
pre{font:6.3pt/1.15 Consolas,monospace;background:#f4f4f4;padding:3px;margin:2px 0;white-space:pre-wrap}
figure{margin:4px 0;break-inside:avoid;text-align:center}figure pre{text-align:left}
img{max-width:100%}figcaption{font-size:7.5pt;font-style:italic}code{font-size:7.8pt}"""
(R / "rapport.html").write_text(f"<!doctype html><meta charset='utf-8'><style>{css}</style>" + "\n".join(corps), encoding="utf-8")
