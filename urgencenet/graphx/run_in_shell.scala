import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** GraphX analysis of the facility->facility transfer graph, one graph per hospital group.
  * Weight = number of transfers. Only intra-group transfers (same sub-graph as GraphFrames). */
object GraphXAnalysis {

  /** PageRank weighted by the number of transfers (GraphX's built-in pageRank ignores edge weights). */
  def weightedPageRank(g: Graph[String, Long], iters: Int = 20, d: Double = 0.85): RDD[(VertexId, Double)] = {
    val n = g.numVertices.toDouble
    val outW = g.aggregateMessages[Long](t => t.sendToSrc(t.attr), _ + _)
    var gr: Graph[(Long, Double), Long] = g.outerJoinVertices(outW)((_, _, w) => (w.getOrElse(0L), 1.0 / n))
    for (_ <- 1 to iters) {
      val contrib = gr.aggregateMessages[Double](t => t.sendToDst(t.srcAttr._2 * t.attr / t.srcAttr._1), _ + _)
      gr = gr.outerJoinVertices(contrib)((_, old, c) => (old._1, (1 - d) / n + d * c.getOrElse(0.0)))
    }
    gr.vertices.mapValues(_._2)
  }

  def main(args: Array[String]): Unit = {
    val base = if (args.nonEmpty) args(0) else "s3a://lake"
    val spark = SparkSession.builder.appName("urgencenet-graphx").getOrCreate()
    import spark.implicits._
    val t0 = System.nanoTime()

    val fac   = spark.read.parquet(s"$base/gold/graph_export/vertices").filter($"type" === "FACILITY").select("id", "hospital_group")
    val trans = spark.read.parquet(s"$base/gold/graph_export/edges").filter($"relationship" === "TRANSFERRED_TO" && $"src" =!= $"dst").select("src", "dst") // self-transfers are data errors
    val groups = fac.select("hospital_group").distinct.as[String].collect.sorted

    val perGroup: Seq[DataFrame] = groups.map { grp =>
      val ids = fac.filter($"hospital_group" === grp).select("id").as[String].rdd.zipWithIndex().cache() // unique Long VertexId
      val idMap = spark.sparkContext.broadcast(ids.collectAsMap())
      val vertices: RDD[(VertexId, String)] = ids.map { case (id, i) => (i, id) }
      val gids = fac.filter($"hospital_group" === grp).select("id")
      val agg = trans.join(gids.withColumnRenamed("id", "src"), "src").join(gids.withColumnRenamed("id", "dst"), "dst")
        .groupBy("src", "dst").count().select("src", "dst", "count")
      val edges: RDD[Edge[Long]] = agg.rdd.map(r => Edge(idMap.value(r.getString(0)), idMap.value(r.getString(1)), r.getLong(2)))
      val g = Graph(vertices, edges, "")

      def toDF[T: scala.reflect.runtime.universe.TypeTag](r: RDD[(VertexId, T)], c: String) = r.map(identity).toDF("vid", c)
      val inW  = g.aggregateMessages[Long](t => t.sendToDst(t.attr), _ + _)
      val outW = g.aggregateMessages[Long](t => t.sendToSrc(t.attr), _ + _)
      val res = vertices.toDF("vid", "id")
        .join(toDF(g.inDegrees.map(identity), "in_deg"), Seq("vid"), "left")
        .join(toDF(g.outDegrees.map(identity), "out_deg"), Seq("vid"), "left")
        .join(toDF(inW.map(identity), "in_weight"), Seq("vid"), "left")
        .join(toDF(outW.map(identity), "out_weight"), Seq("vid"), "left")
        .join(toDF(g.connectedComponents().vertices.map(identity), "component"), Seq("vid"), "left")
        .join(toDF(g.pageRank(0.0001).vertices.map(identity), "pagerank_unweighted"), Seq("vid"), "left")
        .join(toDF(weightedPageRank(g), "pagerank_weighted"), Seq("vid"), "left")
        .na.fill(0).withColumn("hospital_group", lit(grp)).drop("vid")
      println(s"=== $grp : ${g.numVertices} vertices, ${g.numEdges} weighted edges ===")
      res.orderBy(desc("pagerank_weighted")).show(10, truncate = false)
      res.cache()
    }
    val all = perGroup.reduce(_ union _)
    all.write.mode("overwrite").partitionBy("hospital_group").parquet(s"$base/gold/graph_analysis/graphx_metrics")
    println(f"GraphX total time: ${(System.nanoTime() - t0) / 1e9}%.1f s")
    spark.stop()
  }
}
GraphXAnalysis.main(Array("s3a://lake")); System.exit(0)
