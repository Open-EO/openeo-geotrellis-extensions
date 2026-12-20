package org.openeo.geotrellis

import ai.catboost.spark._
import geotrellis.raster.{FloatArrayTile, FloatCellType, Tile}
import org.apache.spark.SparkContext
import org.apache.spark.ml.linalg.{SQLDataTypes, Vectors}
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.{Row, SparkSession}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.util
import java.util.Random
import scala.collection.{Seq, mutable}

class OpenEOProcessScriptBuilderTest {

  private def predictWithDefaultCatBoostClassifier(tiles: mutable.Buffer[Tile], random: Random, predict_expression: String = "predict_catboost"): Seq[Tile] = {
    val spark = SparkSession.builder()
      .master("local[1]")
      .appName("CatBoostClassifierTest")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    // Create training data.
    val srcDataSchema = Seq(
      StructField("features", SQLDataTypes.VectorType),
      StructField("label", IntegerType)
    )
    val trainData = Seq(
      Row(Vectors.dense(4.5, 4, 4.8), 0),
      Row(Vectors.dense(3.1, 3.2, 3.8), 2),
      Row(Vectors.dense(0.13, 0.22, 0.23), 1),
      Row(Vectors.dense(9, 9.6, 9.8), 3)
    )
    val trainDf = spark.createDataFrame(spark.sparkContext.parallelize(trainData.toSeq), StructType(srcDataSchema.toSeq))
    val trainPool = new Pool(trainDf)

    // Fit classifier.
    val classifier = new CatBoostClassifier
    val model = classifier.fit(trainPool)

    // Reduce tiles using classifier predictions.
    val builder = new OpenEOProcessScriptBuilder
    val arguments = new util.HashMap[String, AnyRef]
    arguments.put("model", new util.HashMap[String, String]() {
      {
        put("from_parameter", "context")
      }
    })
    arguments.put("data", "dummy")
    builder.expressionStart(predict_expression, arguments)

    builder.argumentStart("data")
    builder.fromParameter("data")
    builder.argumentEnd()

    builder.expressionEnd(predict_expression, arguments)

    val context = Map[String, Any]("context" -> model)
    val result = builder.generateFunction(context).apply(tiles.toSeq)
    SparkContext.getOrCreate().stop()
    result
  }

  @Test
  def testPredictCatBoost(): Unit = {
    val random = new Random(42)
    val tile0 = FloatArrayTile.empty(4, 4)
    val tile1 = FloatArrayTile.empty(4, 4)
    val tile2 = FloatArrayTile.empty(4, 4)
    for (col <- 0 until 4) {
      for (row <- 0 until 4) {
        tile0.setDouble(col, row, random.nextDouble * 10)
        tile1.setDouble(col, row, random.nextDouble * 10)
        tile2.setDouble(col, row, random.nextDouble * 10)
      }
    }
    val tiles = mutable.Buffer[Tile](tile0, tile1, tile2)
    val result = predictWithDefaultCatBoostClassifier(tiles, random)
    assertEquals(FloatCellType.withDefaultNoData(), result.apply(0).cellType)
    assertEquals(3, result.head.get(0, 0))
    assertEquals(0, result.head.get(0, 1))
    assertEquals(2, result.head.get(0, 2))
    assertEquals(0, result.head.get(3, 2))
    assertEquals(2, result.head.get(3, 3))
  }

  @Test
  def testPredictCatBoostProbabilities(): Unit = {
    val random = new Random(42)
    val tile0 = FloatArrayTile.empty(4, 4)
    val tile1 = FloatArrayTile.empty(4, 4)
    val tile2 = FloatArrayTile.empty(4, 4)
    for (col <- 0 until 4) {
      for (row <- 0 until 4) {
        tile0.setDouble(col, row, random.nextDouble * 10)
        tile1.setDouble(col, row, random.nextDouble * 10)
        tile2.setDouble(col, row, random.nextDouble * 10)
      }
    }
    val tiles = mutable.Buffer[Tile](tile0, tile1, tile2)
    val result = predictWithDefaultCatBoostClassifier(tiles, random, "predict_probabilities")
    // Result = Vector[3] =? Should be Vector[4]
    // result[0] = ArrayTile(4,4,float32) with 16 probabilities => Correct.
    assertEquals(FloatCellType.withDefaultNoData(), result.apply(0).cellType)
    assertEquals(3, result.map(t => t.getDouble(0, 0)).zipWithIndex.maxBy(_._1)._2)
    assertEquals(0, result.map(t => t.getDouble(0, 1)).zipWithIndex.maxBy(_._1)._2)
    assertEquals(2, result.map(t => t.getDouble(0, 2)).zipWithIndex.maxBy(_._1)._2)
    assertEquals(0, result.map(t => t.getDouble(3, 2)).zipWithIndex.maxBy(_._1)._2)
    assertEquals(2, result.map(t => t.getDouble(3, 3)).zipWithIndex.maxBy(_._1)._2)
  }

  @Test
  def testMedianIgnoreAndPreserveNoData(): Unit = {
    import geotrellis.raster.DoubleArrayTile
    import org.junit.jupiter.api.Assertions.assertTrue

    def runMedian(tiles: List[Tile], ignoreNoData: Boolean): Tile = {
      val builder = new OpenEOProcessScriptBuilder
      val args = new util.HashMap[String, AnyRef]()
      args.put("ignore_nodata", Boolean.box(ignoreNoData))
      builder.expressionStart("median", args)
      builder.argumentStart("data")
      builder.fromParameter("data")
      builder.argumentEnd()
      builder.expressionEnd("median", args)
      builder.generateFunction(Map.empty[String, Any]).apply(tiles).head
    }

    // 6 pixels covering counts 0, 1, 2, 3, 4, 5 non-NaN values (in unsorted order)
    val nan = Double.NaN
    val t0 = DoubleArrayTile(Array(nan, 7.0, 9.0, 10.0, 40.0, 50.0), 3, 2)
    val t1 = DoubleArrayTile(Array(nan, nan, 3.0,  2.0, 10.0, 10.0), 3, 2)
    val t2 = DoubleArrayTile(Array(nan, nan, nan,  6.0, 30.0, 30.0), 3, 2)
    val t3 = DoubleArrayTile(Array(nan, nan, nan,  nan, 20.0, 20.0), 3, 2)
    val t4 = DoubleArrayTile(Array(nan, nan, nan,  nan,  nan, 40.0), 3, 2)
    val tiles = List(t0, t1, t2, t3, t4)

    val ignored = runMedian(tiles, ignoreNoData = true)
    assertTrue(ignored.getDouble(0, 0).isNaN)      // 0 valid -> NaN
    assertEquals(7.0, ignored.getDouble(1, 0), 0.0) // 1 valid -> 7.0
    assertEquals(6.0, ignored.getDouble(2, 0), 0.0) // 2 valid (9, 3) -> 6.0
    assertEquals(6.0, ignored.getDouble(0, 1), 0.0) // 3 valid (10, 2, 6) -> 6.0
    assertEquals(25.0, ignored.getDouble(1, 1), 0.0) // 4 valid (40, 10, 30, 20) -> 25.0
    assertEquals(30.0, ignored.getDouble(2, 1), 0.0) // 5 valid (50, 10, 30, 20, 40) -> 30.0

    val preserved = runMedian(tiles, ignoreNoData = false)
    assertTrue(preserved.getDouble(0, 0).isNaN)
    assertTrue(preserved.getDouble(1, 0).isNaN)
    assertTrue(preserved.getDouble(2, 0).isNaN)
    assertTrue(preserved.getDouble(0, 1).isNaN)
    assertTrue(preserved.getDouble(1, 1).isNaN)
    assertEquals(30.0, preserved.getDouble(2, 1), 0.0)
  }
}
