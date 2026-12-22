// Partie 6 - GraphX (Scala) : degres, composantes connexes, PageRank.
// Entree : sommets et aretes exportes par notebooks/partie6_graphframes.ipynb (gold/graph_analysis/).
// Lancer depuis la racine du projet :
//   docker compose exec jupyter /opt/spark/bin/spark-shell -i graphx/Partie6GraphX.scala

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import spark.implicits._

spark.sparkContext.setLogLevel("ERROR")
val DOSSIER = "s3a://lake/gold/graph_analysis/"

// 1) Charger sommets (vid, id, type) et aretes (src_vid, dst_vid, relation)
val sommetsDF = spark.read.parquet(DOSSIER + "sommets")
val aretesDF  = spark.read.parquet(DOSSIER + "aretes")

// GraphX travaille avec des RDD : (Long, attribut) pour les sommets, Edge(src, dst, attribut) pour les aretes
val sommets: RDD[(VertexId, (String, String))] =
  sommetsDF.rdd.map(r => (r.getAs[Long]("vid"), (r.getAs[String]("id"), r.getAs[String]("type"))))
val aretes: RDD[Edge[String]] =
  aretesDF.rdd.map(r => Edge(r.getAs[Long]("src_vid"), r.getAs[Long]("dst_vid"), r.getAs[String]("relation")))

val graphe = Graph(sommets, aretes).cache()
println(s"\n=== Graphe : ${graphe.numVertices} sommets, ${graphe.numEdges} aretes")

// 2) Degres : les sommets qui recoivent le plus de liens
println("\n=== Top 8 degres entrants (qui recoit le plus de liens)")
graphe.inDegrees.join(sommets)
  .map { case (_, (deg, (id, typ))) => (deg, id, typ) }
  .sortBy(-_._1).take(8)
  .foreach { case (deg, id, typ) => println(f"$id%-10s $typ%-11s $deg%5d") }

// 2 bis) degrees (entrants + sortants) sur tout le graphe
println("\n=== Top 5 degrees (tous les liens)")
graphe.degrees.join(sommets).map { case (_, (deg, (id, typ))) => (deg, id, typ) }
  .sortBy(-_._1).take(5)
  .foreach { case (deg, id, typ) => println(f"$id%-10s $typ%-11s $deg%5d") }

// 3) Composantes connexes sur le sous-graphe P2P (wallet -> wallet)
//    Une composante = un groupe de wallets relies entre eux par des virements
val p2p = graphe.subgraph(epred = t => t.attr == "TRANSFERS_TO",
                          vpred = (_, attr) => attr._2 == "wallet")
val composantes = p2p.connectedComponents().vertices          // (sommet, id de sa composante)
val tailles = composantes.map { case (_, comp) => (comp, 1) }.reduceByKey(_ + _)
println(s"\n=== Composantes connexes P2P : ${tailles.count()} groupes")
println("Repartition des tailles (taille -> nombre de groupes) :")
tailles.map { case (_, n) => (n, 1) }.reduceByKey(_ + _).sortByKey().collect()
  .foreach { case (n, k) => println(f"  $n%4d wallets -> $k%5d groupes") }

// 3 bis) Seuil explicite : un petit groupe ferme de 3 a 100 wallets est signale
val idsWallets = composantes.join(sommets).map { case (_, (comp, (id, _))) => (comp, id) }
val isolees = idsWallets.groupByKey().filter { case (_, ws) => ws.size >= 3 && ws.size <= 100 }
  .map { case (_, ws) => val l = ws.toSeq.sorted; (l.head, s"${l.size} wallets isoles", l) }
  .toDF("entite", "detail", "wallets")
println(s"\n=== Composantes isolees (3 a 100 wallets) : ${isolees.count()}")
isolees.show(20, false)
isolees.write.mode("overwrite").parquet(DOSSIER + "cas_inhabituels/cas=composante_isolee")

// 3 ter) Comparaison des degres GraphX / GraphFrames sur le meme sous-graphe des virements
val t0 = System.nanoTime()
val degX = p2p.inDegrees.fullOuterJoin(p2p.outDegrees)
  .map { case (vid, (in, out)) => (vid, (in.getOrElse(0), out.getOrElse(0))) }
val nbDegX = degX.count()
val tempsX = (System.nanoTime() - t0) / 1e9
val gx = degX.join(sommets).map { case (_, ((in, out), (id, _))) => (id, in, out) }.toDF("id", "in_gx", "out_gx")
val gf = spark.read.parquet(DOSSIER + "degres_p2p_graphframes")
val compare = gx.join(gf, Seq("id"), "full_outer").na.fill(0)
val ecarts = compare.filter($"in_gx" =!= $"inDegree" || $"out_gx" =!= $"outDegree").count()
println("\n=== Comparaison des degres (virements)")
println(f"GraphX      : $nbDegX wallets en $tempsX%.2f s")
println(f"GraphFrames : ${gf.count()} wallets en ${gf.select("temps_s").first().getDouble(0)}%.2f s")
println(s"Wallets avec un degre different : $ecarts")
compare.orderBy($"in_gx".desc, $"id").select("id", "in_gx", "inDegree", "out_gx", "outDegree").show(8)

// 4) PageRank sur le sous-graphe P2P : un wallet est "important" si beaucoup de wallets lui envoient
val rangs = p2p.pageRank(0.0001).vertices
val top = rangs.join(sommets).map { case (_, (rang, (id, _))) => (id, rang) }.sortBy(-_._2)
println("\n=== Top 8 PageRank P2P")
top.take(8).foreach { case (id, r) => println(f"$id%-10s $r%8.2f") }

// 5) Export Parquet des resultats
top.toDF("wallet", "pagerank").write.mode("overwrite").parquet(DOSSIER + "graphx_pagerank")
composantes.join(sommets).map { case (_, (comp, (id, _))) => (id, comp) }
  .toDF("wallet", "composante").write.mode("overwrite").parquet(DOSSIER + "graphx_composantes")
println("\nExports : graphx_pagerank, graphx_composantes")

System.exit(0)
