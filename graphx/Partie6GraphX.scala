// Partie 6 - GraphX (Scala) : degres, composantes connexes, PageRank.
// Entree : sommets et aretes exportes par notebooks/partie6_graphframes.ipynb (gold/graph_analysis/).
// Lancer depuis ~/projects/SahlPay :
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

// 3) Composantes connexes sur le sous-graphe P2P (wallet -> wallet)
//    Une composante = un groupe de wallets relies entre eux par des virements
val p2p = graphe.subgraph(epred = t => t.attr == "paie" && t.dstAttr._2 == "wallet",
                          vpred = (_, attr) => attr._2 == "wallet")
val composantes = p2p.connectedComponents().vertices          // (sommet, id de sa composante)
val tailles = composantes.map { case (_, comp) => (comp, 1) }.reduceByKey(_ + _)
println(s"\n=== Composantes connexes P2P : ${tailles.count()} groupes")
println("Repartition des tailles (taille -> nombre de groupes) :")
tailles.map { case (_, n) => (n, 1) }.reduceByKey(_ + _).sortByKey().collect()
  .foreach { case (n, k) => println(f"  $n%4d wallets -> $k%5d groupes") }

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
