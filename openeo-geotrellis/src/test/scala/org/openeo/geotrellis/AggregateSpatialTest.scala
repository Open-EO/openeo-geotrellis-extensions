package org.openeo.geotrellis

import geotrellis.layer.{Bounds, LayoutDefinition, Metadata, SpaceTimeKey, SpatialKey, TileLayerMetadata}
import geotrellis.proj4.LatLng
import geotrellis.raster.{ByteCells, ByteConstantTile, MultibandTile}
import geotrellis.spark._
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.util.SparkUtils
import geotrellis.util.withGetComponentMethods
import geotrellis.vector._
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertTrue, fail}
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}
import org.openeo.geotrellis.ComputeStatsGeotrellisAdapterTest.{polygon1, polygon2}
import org.openeo.geotrellis.aggregate_polygon.SparkAggregateScriptBuilder
import org.openeo.geotrelliscommon.{SparseSpaceOnlyPartitioner, SparseSpaceTimePartitioner, SparseSpatialPartitioner}

import org.apache.spark.sql.SparkSession
import java.nio.file.{Files, Paths}
import java.time.ZonedDateTime
import java.util
import java.util.{TimeZone, stream}
import scala.collection.mutable
import scala.io.Source
import scala.jdk.CollectionConverters._

object AggregateSpatialTest {

  private var sc: SparkContext = _

  @BeforeAll
  def setUpSpark(): Unit = {
    TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
    sc = {

      val conf = new SparkConf().set("spark.driver.bindAddress", "127.0.0.1")
        .set("spark.sql.adaptive.coalescePartitions.parallelismFirst","false")
        .set("spark.sql.adaptive.advisoryPartitionSizeInBytes",(10*1024).toString)


      SparkUtils.createLocalSparkContext(sparkMaster = "local[2]", appName = getClass.getSimpleName, conf)
    }

  }

  def parseCSV(outDir: String, spatioTemporal: Boolean = true): Map[String, scala.Seq[scala.collection.Seq[Double]]] = {
    val stats = mutable.ListBuffer[(String, Int, scala.Seq[Double])]()

    if (!Files.exists(Paths.get(outDir))) {
      // Without this check, an empty collection would be returned.
      throw new Exception("Path does not exist: " + outDir)
    }

    Files.list(Paths.get(outDir)).filter(_.toString.endsWith(".csv")).forEach(path => {
      println(path)
      val bufferedSource = Source.fromFile(path.toFile)

      try {
        for (line <- bufferedSource.getLines().drop(1)) { // skip the header
          val includeTrailingEmptyStrings = -1
          var columnValues = line.split(",", includeTrailingEmptyStrings).map(_.trim).toSeq

          if (!spatioTemporal) {
            columnValues = "no_timestamp" +: columnValues
          }

          def asDouble(s: String) = if (s == "") Double.NaN else s.toDouble

          val timestamp +: geometry +: numbers = columnValues // pattern match against Seq(timestamp, geometry, numbers @ _*) doesn't work?
          stats.append((timestamp, geometry.toInt, numbers.map(asDouble)))
        }
      }
      finally bufferedSource.close()
    })

    if(stats.isEmpty) {
      return Map[String, scala.Seq[scala.Seq[Double]]]()
    }
    val nbGeometries = stats.map(_._2).distinct.max +1

    val groupedStats = stats
      .groupBy { case (timestamp, _, _) => timestamp }
      .view.mapValues { timestampedValues => {
        val theNumbers: Array[scala.collection.Seq[Double]] = Array.fill(nbGeometries)(scala.collection.Seq.fill(1)(Double.NaN))
        timestampedValues

          .foreach { case (_, geometry, numbers) => theNumbers(geometry) = numbers.toSeq }
        theNumbers.toSeq
      }
      }.toMap

    groupedStats.foreach(println)
    groupedStats
  }

  def assertEqualTimeseriesStats(expected: scala.collection.Seq[scala.collection.Seq[Double]], actual: scala.collection.Seq[scala.collection.Seq[Double]], delta:Double=1e-6): Unit = {
    println(s"expected: $expected")
    println(s"actual: $actual")
    assertEquals(expected.length, actual.length, "should have same polygon count")
    expected.indices.foreach { i =>
      assertArrayEquals(expected(i).toArray, actual(i).toArray, delta, "should have same band stats")
    }
  }

  @AfterAll
  def tearDownSpark(): Unit = {
    sc.stop()
  }

  /**
   * Partitioner index variants used to exercise the single-point timeseries retrieval below,
   * covering both the default partitioner and SparseSpaceTimePartitioner/SparseSpatialPartitioner
   * with and without known keys.
   */
  def singlePointPartitionerVariants: java.util.stream.Stream[Arguments] = util.Arrays.stream(Array(
    Arguments.of("default"),
    Arguments.of("sparseWithKeys"),
    Arguments.of("sparseNoKeys"),
  ))
}

class AggregateSpatialTest {

  import AggregateSpatialTest._

  private val computeStatsGeotrellisAdapter = new ComputeStatsGeotrellisAdapter()


  private def buildCubeRdd(from: ZonedDateTime, to: ZonedDateTime): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = {
    val tile10 = new ByteConstantTile(10.toByte, 256, 256, ByteCells.withNoData(Some(255.byteValue())))
    val datacube = TestOpenEOProcesses.tileToSpaceTimeDataCube(tile10).withContext(_.filter { case (key, _) => !(key.time isBefore from) && !(key.time isAfter to) })
    val polygonExtent = polygon1.extent.combine(polygon2.extent)
    val updatedMetadata = datacube.metadata.copy(
      extent = polygonExtent,
      crs = LatLng,
      layout = LayoutDefinition(polygonExtent, datacube.metadata.tileLayout)
    )

    ContextRDD(datacube, updatedMetadata)
  }

  /**
   * indexReduction used for the sparse partitioner variants below.
   */
  private val sparseIndexReduction = 7

  /**
   * Wraps a SpaceTimeKey cube with a fresh partitioner using the given index: reused from
   * org.openeo.geotrellis.MergeCubesSpec#repartitionWithIndex.
   */
  private def repartitionSpaceTimeWithIndex(cube: MultibandTileLayerRDD[SpaceTimeKey], index: PartitionerIndex[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val kb: Bounds[SpaceTimeKey] = cube.metadata.getComponent[Bounds[SpaceTimeKey]]
    val partitioner = SpacePartitioner[SpaceTimeKey](kb)(implicitly, implicitly, index)
    ContextRDD(cube.partitionBy(partitioner), cube.metadata)
  }

  /** Same as repartitionSpaceTimeWithIndex, but for a pure spatial (SpatialKey) cube. */
  private def repartitionSpatialWithIndex(cube: MultibandTileLayerRDD[SpatialKey], index: PartitionerIndex[SpatialKey]): MultibandTileLayerRDD[SpatialKey] = {
    val kb: Bounds[SpatialKey] = cube.metadata.getComponent[Bounds[SpatialKey]]
    val partitioner = SpacePartitioner[SpatialKey](kb)(implicitly, implicitly, index)
    ContextRDD(cube.partitionBy(partitioner), cube.metadata)
  }

  /**
   * Reuses the partitioner variant approach of org.openeo.geotrellis.MergeCubesSpec#withPartitionerVariant:
   * "default" leaves the cube's own partitioner untouched, while "sparseWithKeys"/"sparseNoKeys"
   * repartition it with a SparseSpaceTimePartitioner (indexReduction = sparseIndexReduction),
   * with and without the known keys respectively.
   */
  private def withPartitionerVariantSpaceTime(cube: MultibandTileLayerRDD[SpaceTimeKey], variant: String): MultibandTileLayerRDD[SpaceTimeKey] = {
    variant match {
      case "default" => cube
      case "sparseWithKeys" | "sparseNoKeys" =>
        val allKeys = cube.map(_._1).distinct().collect()
        val indices = allKeys.map(SparseSpaceTimePartitioner.toIndex(_, sparseIndexReduction)).distinct.sorted
        val theKeys = if (variant == "sparseWithKeys") Some(allKeys) else None
        repartitionSpaceTimeWithIndex(cube, new SparseSpaceTimePartitioner(indices, sparseIndexReduction, theKeys = theKeys))
      case other =>
        fail(s"Unknown partitioner variant: $other")
    }
  }

  /** Same as withPartitionerVariantSpaceTime, but based on SparseSpatialPartitioner for a pure spatial cube. */
  private def withPartitionerVariantSpatial(cube: MultibandTileLayerRDD[SpatialKey], variant: String): MultibandTileLayerRDD[SpatialKey] = {
    variant match {
      case "default" => cube
      case "sparseWithKeys" | "sparseNoKeys" =>
        val allKeys = cube.map(_._1).distinct().collect()
        val indices = allKeys.map(SparseSpaceOnlyPartitioner.toIndex(_, sparseIndexReduction)).distinct.sorted
        val theKeys = if (variant == "sparseWithKeys") Some(allKeys) else None
        repartitionSpatialWithIndex(cube, new SparseSpatialPartitioner(indices, sparseIndexReduction, theKeys = theKeys))
      case other =>
        fail(s"Unknown partitioner variant: $other")
    }
  }

  /**
   * Covers retrieving a timeseries for a single point geometry, across the partitioner
   * variants that can occur on a SpaceTimeKey input datacube: the default partitioner, and
   * SparseSpaceTimePartitioner (indexReduction = 7) with and without known keys.
   */
  @ParameterizedTest
  @MethodSource(Array("singlePointPartitionerVariants"))
  def single_point_timeseries_from_spacetime_datacube(variant: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    val countMap = new util.HashMap[String, Object]()
    countMap.put("condition", true.asInstanceOf[Object])
    builder.expressionEnd("min", new util.HashMap[String, Object]())
    builder.expressionEnd("mean", new util.HashMap[String, Object]())
    builder.expressionEnd("count", countMap)

    val from = ZonedDateTime.parse("2017-01-01T00:00:00Z")
    val cube = withPartitionerVariantSpaceTime(buildCubeRdd(from, to = ZonedDateTime.now()), variant)

    val pointWkt = polygon1.getCentroid.toWKT()
    val pointsCrs = LatLng

    val outDir = s"/tmp/single_point_timeseries_from_spacetime_datacube_$variant"

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(builder, cube,
      util.Arrays.asList(pointWkt), s"EPSG:${pointsCrs.epsgCode.get}", outDir)

    val groupedStats = parseCSV(outDir)

    for ((_, stats) <- groupedStats) assertEqualTimeseriesStats(Seq(
      Seq(10, 10, 1, Double.NaN, Double.NaN, 1)), // single point
      stats)
  }

  /**
   * Same as single_point_timeseries_from_spacetime_datacube, but for a pure spatial (SpatialKey)
   * input datacube, covering the default partitioner and SparseSpatialPartitioner
   * (indexReduction = 7) with and without known keys.
   */
  @ParameterizedTest
  @MethodSource(Array("singlePointPartitionerVariants"))
  def single_point_timeseries_from_spatial_datacube(variant: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd("min", new util.HashMap[String, Object]())
    builder.expressionEnd("mean", new util.HashMap[String, Object]())

    val from = ZonedDateTime.parse("2017-01-01T00:00:00Z")
    val spatialCubeBase = buildCubeRdd(from, to = ZonedDateTime.now()).toSpatial(from)
    val spatialCube = withPartitionerVariantSpatial(spatialCubeBase, variant)

    val pointWkt = polygon1.getCentroid.toWKT()
    val geometriesCrs = LatLng

    val outDir = s"/tmp/single_point_timeseries_from_spatial_datacube_$variant"

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_spatial_datacube(builder, spatialCube,
      util.Arrays.asList(pointWkt), s"EPSG:${geometriesCrs.epsgCode.get}", outDir)

    val groupedStats = parseCSV(outDir, spatioTemporal = false)

    for ((_, stats) <- groupedStats) assertEqualTimeseriesStats(Seq(
      Seq(10, 10.0, Double.NaN, Double.NaN)), // single point
      stats)
  }

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasMTDAData")
  @Test def computeVectorCube_on_datacube_from_polygons(): Unit = {
    val cube = LayerFixtures.sentinel2B04Layer
    val outDir = Files.createTempDirectory("csvoutput_computeVectorCube").toString
    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube("max",cube,LayerFixtures.b04Polygons,outDir)
  }

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasHttpCredentials")
  @Test def multiple_statistics(): Unit = {
    val cube = LayerFixtures.sentinel2B04Layer

    val builder= new SparkAggregateScriptBuilder
    val emptyMap = new util.HashMap[String,Object]()
    val countMap = new util.HashMap[String,Object]()
    countMap.put("condition",true.asInstanceOf[Object])
    builder.expressionEnd("min",emptyMap)
    builder.expressionEnd("median",emptyMap)
    builder.expressionEnd("mean",emptyMap)
    builder.expressionEnd("max",emptyMap)
    builder.expressionEnd("sd",emptyMap)
    builder.expressionEnd("sum",emptyMap)
    builder.expressionEnd("count",emptyMap)
    builder.expressionEnd("count",countMap)
    val outDir = Files.createTempDirectory("csvoutput_multiple_statistics").toString
    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(builder,cube,LayerFixtures.b04Polygons,outDir)

    val groupedStats = parseCSV(outDir).toSeq.sortBy(_._1).map(_._2)
    val thePolygons = ProjectedPolygons.reproject(LayerFixtures.b04Polygons, cube.metadata.crs)
    var polygonIndex = 0

    def nd(d:Double):Double = {
      if(d.isNaN) {
        32767.0
      }else{
        d
      }
    }
    for(geom:Geometry <- thePolygons.polygons){
      val histograms = LayerFixtures.b04Raster.mask(geom).tile.histogram

      var dateIndex = 0
      for( h <- histograms) {
        val ignoreNodata = h.mutable()
        ignoreNodata.uncountItem(32767)
        val expected = groupedStats(dateIndex)(polygonIndex)
        if(ignoreNodata.totalCount()!=0){
          val count = nd(expected(6))
          assertEquals(count,ignoreNodata.totalCount().toDouble,0.1)

          val diff = math.abs(nd(expected(2)) - ignoreNodata.mean().get)
          if( diff>2){
            //TODO: seems to be something wrong with mean from histogram??
            if(count > 10)
              println(s"large diff ${diff}")
            else
              println("large diff for low number")
          }else{
            if(!ignoreNodata.mean().get.isNaN) {
              assertEquals(nd(expected(2)) ,ignoreNodata.mean().get,2.1)
              //assertEquals(nd(expected(1)) ,ignoreNodata.median().get,6.1)//medians have some room for rounding
            }
          }
          assertEquals(nd(expected(0)),ignoreNodata.minValue().get,0.1)
          assertEquals(nd(expected(3)),ignoreNodata.maxValue().get,0.1)
        }
        dateIndex = dateIndex +1
      }
      polygonIndex = polygonIndex + 1
    }
  }

  @Test
  def compute_median_timeseries_on_datacube_from_polygons(): Unit = {
    val from_date = "2017-01-01T00:00:00Z"
    val to_date = "2017-03-10T00:00:00Z"

    val builder= new SparkAggregateScriptBuilder
    val emptyMap = new util.HashMap[String,Object]()
    builder.expressionEnd("median",emptyMap)

    val outDir = "/tmp/csvoutput2"
    val time = ZonedDateTime.parse(to_date)
    val dataCube = buildCubeRdd(ZonedDateTime.parse(from_date), time)
    val cubeWithBandNames = new OpenEOProcesses().wrapCube(dataCube)
    cubeWithBandNames.openEOMetadata.setBandNames( Seq("B04", "B05").asJava)
    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(
      builder,
      cubeWithBandNames,
      ProjectedPolygons(Seq(polygon1, polygon2), "EPSG:4326"),
        outDir
    )
    val headers: stream.Stream[String] = Files.list(Paths.get(outDir)).filter(_.toString.endsWith(".csv")).map(path => Source.fromFile(path.toFile).getLines().next())

    assertEquals("date,feature_index,B04,B05",headers.findFirst().get())
    val groupedStats = parseCSV(outDir)
    val keys = Seq("2017-01-01T00:00:00.000Z", "2017-01-15T00:00:00.000Z", "2017-02-01T00:00:00.000Z")
    println(groupedStats)
    keys.foreach(k => assertEqualTimeseriesStats(
      Seq(Seq(10.0, Double.NaN), Seq(10.0, Double.NaN)), groupedStats(k)
    ))
  }

  @Test
  def compute_generic_timeseries_from_datacube(): Unit = {
    val builder = new SparkAggregateScriptBuilder

    val emptyMap = new util.HashMap[String, Object]()
    val countMap = new util.HashMap[String, Object]()
    countMap.put("condition", true.asInstanceOf[Object])

    builder.expressionEnd("min", emptyMap)
    builder.expressionEnd("mean", emptyMap)
    builder.expressionEnd("count", countMap)

    val from = ZonedDateTime.parse("2017-01-01T00:00:00Z")

    val cube = buildCubeRdd(from, to = ZonedDateTime.now())

    val pointWkts = Seq(polygon1, polygon2).map(_.getCentroid.toWKT())
    val pointsCrs = LatLng

    val outDir = "/tmp/compute_generic_timeseries_from_datacube"

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(builder, cube, pointWkts.asJava,
      s"EPSG:${pointsCrs.epsgCode.get}", outDir)

    val groupedStats = parseCSV(outDir)

    for ((_, stats) <- groupedStats) assertEqualTimeseriesStats(Seq(
      Seq(10, 10, 1, Double.NaN, Double.NaN, 1), // point1
      Seq(10, 10, 1, Double.NaN, Double.NaN, 1)), // point2
      stats)
  }

  @Test
  def compute_generic_timeseries_from_spatial_datacube(): Unit = {
    val builder = new SparkAggregateScriptBuilder
    val emptyMap = new util.HashMap[String, Object]()

    builder.expressionEnd("min", emptyMap)
    builder.expressionEnd("mean", emptyMap)

    assertTrue(builder.nodataIsIgnored)

    val from = ZonedDateTime.parse("2017-01-01T00:00:00Z")

    val spatialCube = buildCubeRdd(from, to = ZonedDateTime.now())
      .toSpatial(from)

    val geometryWkts = Seq(polygon1, polygon2.getCentroid).map(_.toWKT())
    val geometriesCrs = LatLng

    val outDir = "/tmp/compute_generic_timeseries_from_spatial_datacube"

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_spatial_datacube(builder, spatialCube,
      geometryWkts.asJava, s"EPSG:${geometriesCrs.epsgCode.get}", outDir)

    val groupedStats = parseCSV(outDir, spatioTemporal = false)

    for ((_, stats) <- groupedStats) assertEqualTimeseriesStats(Seq(
      Seq(10, 10.0, Double.NaN, Double.NaN), // geometry1
      Seq(10, 10.0, Double.NaN, Double.NaN)), // geometry2
      stats)
  }

  private def spatialCubeAndWkts() = {
    val from = ZonedDateTime.parse("2017-01-01T00:00:00Z")
    val spatialCube = buildCubeRdd(from, to = ZonedDateTime.now()).toSpatial(from)
    val wkts = Seq(polygon1, polygon2.getCentroid).map(_.toWKT()).asJava
    (spatialCube, wkts)
  }

  @Test
  def compute_generic_timeseries_from_spatial_datacube_to_parquet(): Unit = {
    val (spatialCube, wkts) = spatialCubeAndWkts()
    val outDir = Files.createTempDirectory("spatial_parquet").resolve("result").toString

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_spatial_datacube(
      "mean", spatialCube, wkts, s"EPSG:${LatLng.epsgCode.get}", outDir, "parquet", "file")

    val rows = SparkSession.builder().getOrCreate().read.parquet("file://" + outDir).collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertEquals(Set(10.0), rows.map(_.get(1).asInstanceOf[Double]).toSet)
  }

  @Test
  def compute_generic_timeseries_from_spatial_datacube_with_process_graph_builder_to_parquet(): Unit = {
    val (spatialCube, wkts) = spatialCubeAndWkts()
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd("mean", new util.HashMap[String, Object]())
    val outDir = Files.createTempDirectory("spatial_parquet_builder").resolve("result").toString

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_spatial_datacube(
      builder, spatialCube, wkts, s"EPSG:${LatLng.epsgCode.get}", outDir, "parquet", "file")

    val rows = SparkSession.builder().getOrCreate().read.parquet("file://" + outDir).collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertEquals(Set(10.0), rows.map(_.get(1).asInstanceOf[Double]).toSet)
  }

  @Test
  def compute_generic_timeseries_from_spatial_datacube_in_memory(): Unit = {
    val (spatialCube, wkts) = spatialCubeAndWkts()

    val df = computeStatsGeotrellisAdapter.compute_generic_timeseries_dataframe_from_spatial_datacube(
      "mean", spatialCube, wkts, s"EPSG:${LatLng.epsgCode.get}")

    assertEquals("feature_index", df.columns.head)
    val rows = df.collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertEquals(Set(10.0), rows.map(_.get(1).asInstanceOf[Double]).toSet)
  }

  private def spaceTimeCubeAndPointWkts() = {
    val cube = buildCubeRdd(ZonedDateTime.parse("2017-01-01T00:00:00Z"), to = ZonedDateTime.now())
    val wkts = Seq(polygon1, polygon2).map(_.getCentroid.toWKT()).asJava
    (cube, wkts)
  }

  @Test
  def compute_generic_timeseries_from_datacube_wkt_to_parquet(): Unit = {
    val (cube, wkts) = spaceTimeCubeAndPointWkts()
    val outDir = Files.createTempDirectory("wkt_parquet").resolve("result").toString

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(
      "mean", cube, wkts, s"EPSG:${LatLng.epsgCode.get}", outDir, "parquet", "file")

    val rows = SparkSession.builder().getOrCreate().read.parquet("file://" + outDir).collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertTrue(rows.map(_.getAs[java.sql.Timestamp]("date")).toSet.size > 1)
    assertEquals(Set(10.0), rows.map(_.get(2).asInstanceOf[Double]).toSet)
  }

  @Test
  def compute_generic_timeseries_from_datacube_wkt_with_process_graph_builder_to_parquet(): Unit = {
    val (cube, wkts) = spaceTimeCubeAndPointWkts()
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd("mean", new util.HashMap[String, Object]())
    val outDir = Files.createTempDirectory("wkt_parquet_builder").resolve("result").toString

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(
      builder, cube, wkts, s"EPSG:${LatLng.epsgCode.get}", outDir, "parquet", "file")

    val rows = SparkSession.builder().getOrCreate().read.parquet("file://" + outDir).collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertEquals(Set(10.0), rows.map(_.get(2).asInstanceOf[Double]).toSet)
  }

  @Test
  def compute_generic_timeseries_from_datacube_wkt_in_memory(): Unit = {
    val (cube, wkts) = spaceTimeCubeAndPointWkts()

    val df = computeStatsGeotrellisAdapter.compute_generic_timeseries_dataframe_from_datacube(
      "mean", cube, wkts, s"EPSG:${LatLng.epsgCode.get}")

    assertEquals(Seq("date", "feature_index"), df.columns.take(2).toSeq)
    val rows = df.collect()
    assertEquals(Set(0, 1), rows.map(_.getAs[Int]("feature_index")).toSet)
    assertEquals(Set(10.0), rows.map(_.get(2).asInstanceOf[Double]).toSet)
  }

  private[geotrellis] def createQuantiles( qValue: Int) = {
    val builder = new SparkAggregateScriptBuilder
    val arguments = new util.HashMap[String, Object]()
    arguments.put("q", qValue.asInstanceOf[Object])

    builder.expressionStart("quantiles", arguments)
    builder.argumentStart("data")
    builder.argumentEnd()
    builder.constantArgument("q", qValue)
    builder.expressionEnd("quantiles", arguments)
    builder
  }

  @Test
  def compute_timeseries_large_area_with_nodata():Unit = {

    val testCollection = LayerFixtures.randomNoiseLayer(PixelType.Float, cols = 1024, rows = 1024)

    val collectionWithNoData = testCollection.withContext(_.mapValues(_.mapDouble { (b,t) => {
      if(t >50.0) {
        Double.NaN
      }else{
        t
      }
    }} ))

    val builder = createQuantiles(2)

    val outDir = "/tmp/compute_timeseries_large_area"

    assertTrue(builder.nodataIsIgnored)

    computeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube(builder, collectionWithNoData,
      ProjectedPolygons.fromExtent(collectionWithNoData.metadata.extent,s"EPSG:${collectionWithNoData.metadata.crs.epsgCode.get}"), outDir)

    val groupedStats = parseCSV(outDir)

    for ((_, stats) <- groupedStats) assertEqualTimeseriesStats(Seq(
      Seq(34.98)),
      stats, 1e-1)
  }
}
