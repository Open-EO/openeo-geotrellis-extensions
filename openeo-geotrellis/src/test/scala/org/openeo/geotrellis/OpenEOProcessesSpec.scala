package org.openeo.geotrellis

import com.fasterxml.jackson.databind.ObjectMapper
import geotrellis.layer.{SpaceTimeKey, _}
import geotrellis.proj4.{CRS, LatLng, WebMercator}
import geotrellis.raster.ResampleMethods.NearestNeighbor
import geotrellis.raster._
import geotrellis.raster.buffer.BufferedTile
import geotrellis.raster.geotiff.GeoTiffRasterSource
import geotrellis.raster.io.geotiff._
import geotrellis.raster.mapalgebra.focal.{Convolve, Kernel, TargetCell}
import geotrellis.raster.resample.ResampleMethod
import geotrellis.raster.testkit.RasterMatchers
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.spark.util.SparkUtils
import geotrellis.spark.{MultibandTileLayerRDD, _}
import geotrellis.util._
import geotrellis.vector._
import org.apache.commons.io.{FileUtils, IOUtils}
import org.apache.hadoop.hdfs.HdfsConfiguration
import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.rdd.RDD
import org.apache.spark.{ShuffleDependency, SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.{AfterAll, BeforeAll, DisplayName, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments.arguments
import org.junit.jupiter.params.provider.{Arguments, MethodSource}
import org.openeo.geotrellis.AggregateSpatialTest.{assertEqualTimeseriesStats, parseCSV}
import org.openeo.geotrellis.LayerFixtures._
import org.openeo.geotrellis.OpenEOProcessesSpec.getDatesForCube
import org.openeo.geotrellis.aggregate_polygon.intern.splitOverlappingPolygons
import org.openeo.geotrellis.aggregate_polygon.{AggregatePolygonProcess, SparkAggregateScriptBuilder}
import org.openeo.geotrellis.file.Sentinel2RadiometryPyramidFactory
import org.openeo.geotrellis.geotiff.{ContextSeq, saveRDD, saveRDDTemporal}
import org.openeo.geotrellis.layers.FileLayerProviderTest
import org.openeo.geotrellis.testutil.stac._
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, ConfigurableSpaceTimePartitioner, ConfigurableSpatialPartitionerReduceZ, DataCubeParameters, DatacubeSupport, SpaceTimeByMonthPartitioner, SparseSpaceOnlyPartitioner, SparseSpaceTimePartitioner}
import org.openeo.sparklisteners.GetInfoSparkListener

import java.io.File
import java.nio.file.{Files, Path, Paths}
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.jdk.StreamConverters._

object OpenEOProcessesSpec {
  // Methods with attributes get called in a non-intuitive order:
  // - BeforeAll
  // - ParameterizedTest
  // - AfterAll
  // - BeforeClass
  // - AfterClass
  //
  // This order feels arbitrary, so I made the code robust against order changes.

  private var _sc: Option[SparkContext] = None

  private def sc: SparkContext = {
    if (_sc.isEmpty) {
      val config = new HdfsConfiguration
      //config.set("hadoop.security.authentication", "kerberos")
      UserGroupInformation.setConfiguration(config)

      val conf = new SparkConf().setMaster("local[2]") //.set("spark.driver.bindAddress", "127.0.0.1")
        .set("spark.kryoserializer.buffer.max", "512m")
        .set("spark.rdd.compress", "true")
      //conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      _sc = Some(SparkUtils.createLocalSparkContext(sparkMaster = "local[2]", appName = getClass.getSimpleName, conf))
    }
    _sc.get
  }

  @BeforeAll
  def setUpSpark_BeforeClass(): Unit = sc

  @BeforeAll
  def setUpSpark_BeforeAll(): Unit = sc

  var gotAfterAll = false

  @AfterAll
  def tearDownSpark_AfterAll(): Unit = {
    gotAfterAll = true
    maybeStopSpark()
  }

  var gotAfterClass = false

  @AfterAll
  def tearDownSpark_AfterClass(): Unit = {
    gotAfterClass = true
    maybeStopSpark()
  }

  def maybeStopSpark(): Unit = {
    if (gotAfterAll && gotAfterClass) {
      if (_sc.isDefined) {
        _sc.get.stop()
        _sc = None
      }
    }
  }

  def getPixel(layer:MultibandTileLayerRDD[SpaceTimeKey]): Array[Int] = {
    new OpenEOProcesses().filterEmptyTile(layer).groupBy(_._1).mapValues(values => {
      val raster: Raster[MultibandTile] = ContextSeq(values.map(v => (v._1.spatialKey, v._2)), layer.metadata).stitch()
      raster.tile.band(0).get(0,0)
    }).collect().sortBy(_._1.instant).map(_._2)
  }

  def applyMaskParams: java.util.stream.Stream[Arguments] = util.Arrays.stream(Array(
    arguments(None, None),
    arguments(None, Some(Constant0Partitioner)),
    arguments(Some(Constant0Partitioner), None),
    arguments(Some(Constant0Partitioner), Some(Constant1Partitioner)),
    arguments(Some(Constant0Partitioner), Some(Constant0Partitioner)),
  ))

  private def getWavyMask: MutableArrayTile = {
    val size = 256
    val arr = ListBuffer[Byte]()
    for {
      row <- 1 to size
      col <- 1 to size
    } {
      // Make a small shape to make it easier to debug:
      arr += {
        if (row < math.sin(col / 10.0) * size / 3 + size / 2) 1.toByte else 0.toByte
      }
    }

    val tile = ByteConstantNoDataArrayTile.apply(arr.toArray, size, size)
    tile.set(0, 0, 1)
    tile.set(0, 1, tile.cellType.noDataValue)
    tile
  }

  private def getDatesForCube() = {
    val defaultStartDate = ZonedDateTime.parse("2019-01-21T00:00:00Z")
    val dates = (0 to 4).map(defaultStartDate.plusDays(_)).toList
    dates
  }

  def aggregateTemporalTestParams(): java.util.stream.Stream[Arguments] = {
    val pixelTypes = PixelType.values()
    val byTile = new ByTileSpacetimePartitioner()
    val byTileWithKeys = new ByTileSpacetimePartitioner(Some(Array(SpatialKey(0,0),SpatialKey(1,1))))
    val dates = getDatesForCube()

    val keys = Array(SpatialKey(0, 0), SpatialKey(1, 1)).flatMap(key => dates.map(d => SpaceTimeKey(key, TemporalKey(d))))
    val reduction = 2
    val indices = keys.map(k=> SparseSpaceTimePartitioner.toIndex(k,reduction))
    val sparseWithKeys = new SparseSpaceTimePartitioner(indices, reduction, Some(keys))
    pixelTypes.flatMap(pt => Seq( arguments(pt, null,1374: java.lang.Integer),arguments(pt, byTile,36: java.lang.Integer),arguments(pt, byTileWithKeys,8: java.lang.Integer),arguments(pt, sparseWithKeys,16: java.lang.Integer))).to(LazyList).asJava.stream()

  }
}

object Constant0Partitioner extends PartitionerIndex[SpaceTimeKey] {
  val constant = 0

  def toIndex(key: SpaceTimeKey): BigInt = {
    println("toIndex(" + key + ") returns: " + constant)
    constant
  }

  def indexRanges(keyRange: (SpaceTimeKey, SpaceTimeKey)): Seq[(BigInt, BigInt)] = {
    // Emile: Not sure what this function should do,
    // but as there is only one partition that can get returned, this can't be wrong.
    Seq((toIndex(keyRange._1), toIndex(keyRange._2)))
  }
}

object Constant1Partitioner extends PartitionerIndex[SpaceTimeKey] {
  val constant = 1

  def toIndex(key: SpaceTimeKey): BigInt = {
    println("toIndex(" + key + ") returns: " + constant)
    constant
  }

  def indexRanges(keyRange: (SpaceTimeKey, SpaceTimeKey)): Seq[(BigInt, BigInt)] = {
    // Emile: Not sure what this function should do,
    // but as there is only one partition that can get returned, this can't be wrong.
    Seq((toIndex(keyRange._1), toIndex(keyRange._2)))
  }
}

class OpenEOProcessesSpec extends RasterMatchers {

  @Test
  def sparseSpaceTimePartitionerEqualityIncludesIndicesForOldAndNewPartitionTargets(): Unit = {
    val candidateKeys = for {
      day <- 0 until 5
      col <- 0 until 32
      row <- 0 until 32
    } yield SpaceTimeKey(col, row, day.toLong * 24 * 60 * 60 * 1000)

    val bounds = KeyBounds(SpaceTimeKey(0, 0, 0L), SpaceTimeKey(31, 31, 4L * 24 * 60 * 60 * 1000))
    val spark = OpenEOProcessesSpec.sc
    val reductionsByLimit = Seq(64, 500).map { maxPartitionSizeMb =>
      maxPartitionSizeMb -> DatacubeSupport.optimalReductionForSparseKeys(
        candidateKeys, maxPartitionSizeMb, 128 * 128, 32, 2
      )._1
    }.toMap
    assertNotEquals(reductionsByLimit(64), reductionsByLimit(500),
      "The 64 MB and former 500 MB limits should exercise different sparse partition layouts")

    Seq(64, 500).foreach { maxPartitionSizeMb =>
      val reduction = reductionsByLimit(maxPartitionSizeMb)
      val indexedKeys = candidateKeys.map(key => (SparseSpaceTimePartitioner.toIndex(key, reduction), key))
      val distinctIndices = indexedKeys.map(_._1).distinct.sorted
      assertTrue(distinctIndices.length >= 3)

      val sourceIndex = new SparseSpaceTimePartitioner(distinctIndices.take(2).toArray, reduction)
      val targetIndex = new SparseSpaceTimePartitioner(distinctIndices.slice(1, 3).toArray, reduction)
      assertTrue(!sourceIndex.equals(targetIndex), s"Different sparse indices must not compare equal at $maxPartitionSizeMb MB")
      assertEquals(sourceIndex.hashCode(), new SparseSpaceTimePartitioner(distinctIndices.take(2).toArray, reduction).hashCode())

      val sharedIndex = distinctIndices(1)
      val sharedKey = indexedKeys.find(_._1 == sharedIndex).get._2
      val sourcePartitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly, implicitly, sourceIndex)
      val targetPartitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly, implicitly, targetIndex)
      assertTrue(sourcePartitioner.getPartition(sharedKey) != targetPartitioner.getPartition(sharedKey))

      val extent = Extent(0, 0, 32, 32)
      val metadata = TileLayerMetadata(
        DoubleConstantNoDataCellType,
        LayoutDefinition(extent, TileLayout(32, 32, 1, 1)),
        extent,
        LatLng,
        bounds
      )
      val keysInSharedRegion = indexedKeys.filter(_._1 == sharedIndex).map(_._2).distinct
      val input = ContextRDD(spark.parallelize(keysInSharedRegion.map(_ -> 1), 1).partitionBy(sourcePartitioner), metadata)
      val transformed = ContextRDD(input.mapPartitions(
        _.map { case (key, value) => (key, value) },
        preservesPartitioning = true
      ), metadata)
      val repartitioned = targetPartitioner(transformed)
      val placements = repartitioned.mapPartitionsWithIndex { (partition, records) =>
        records.map { case (key, _) => (partition, targetPartitioner.getPartition(key)) }
      }.collect()

      assertEquals(keysInSharedRegion.size, placements.length, s"No keys may be lost at $maxPartitionSizeMb MB")
      assertTrue(placements.forall { case (actual, expected) => actual == expected },
        s"Shared keys must be routed by the target sparse index at $maxPartitionSizeMb MB")
    }
  }

  def time[R](block: => R): R = {
    val t0 = System.nanoTime()
    val result = block    // call-by-name
    val t1 = System.nanoTime()
    println("Elapsed time: " + (t1 - t0) + "ns")
    result
  }

  private val pyramidFactory = new Sentinel2RadiometryPyramidFactory

  private def dataCube(minDateString: String, maxDateString: String, bbox: Extent, srs: String) = {
    val pyramid = pyramidFactory.pyramid_seq(bbox, srs, minDateString, maxDateString, java.util.Arrays.asList(1, 2))
    System.out.println("pyramid = " + pyramid)

    val pyramidAsMap = pyramid.toMap
    val maxZoom = pyramidAsMap.keys.max
    val datacube = pyramidAsMap.get(maxZoom).get
    datacube
  }


  /**
    * Test created in the frame of:
    * https://github.com/locationtech/geotrellis/issues/3168
   */
  @ParameterizedTest
  @MethodSource(Array("applyMaskParams"))
  def applyMask(indexImage: Option[PartitionerIndex[SpaceTimeKey]], indexMask: Option[PartitionerIndex[SpaceTimeKey]]): Unit = {
    val date = ZonedDateTime.parse("2017-01-01T00:00:00Z").plusDays(1)
    val dates = List(date)
    val extentTAP4326 = Extent(5.07, 51.215, 5.08, 51.22)
    // converted with http://bboxfinder.com/
    val extentTAP3857 = Extent(564389 - 10, 6659413 - 10, 565503 + 10, 6660301 + 10)

    var dataCubeContextRDD: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(
      extent = extentTAP3857,
      crs = CRS.fromName("EPSG:3857"),
      dates = Some(dates)
    )

    val maskTile = OpenEOProcessesSpec.getWavyMask
    var maskRDD = buildSpatioTemporalDataCube(List(maskTile).asJava, dates.map(_.toString), Some(extentTAP4326))

    if (indexImage.isDefined) {
      val partitioner = SpacePartitioner(dataCubeContextRDD.metadata.bounds)(implicitly, implicitly, indexImage.get)
      dataCubeContextRDD = new ContextRDD(dataCubeContextRDD.partitionBy(partitioner), dataCubeContextRDD.metadata)
    }

    if (indexMask.isDefined) {
      val partitioner = SpacePartitioner(maskRDD.metadata.bounds)(implicitly, implicitly, indexMask.get)
      maskRDD = new ContextRDD(maskRDD.partitionBy(partitioner), maskRDD.metadata)
    }

    val dataCubeContextRDD_thread = dataCubeContextRDD.map(_ => Thread.currentThread().getName).collect()
    val maskRDD_thread = maskRDD.map(_ => Thread.currentThread().getName).collect()
    println("dataCubeContextRDD_thread: " + dataCubeContextRDD_thread.mkString)
    println("maskRDD_thread: " + maskRDD_thread.mkString)

    val maskedCube: MultibandTileLayerRDD[SpaceTimeKey] = new OpenEOProcesses().rasterMask(
      dataCubeContextRDD,
      maskRDD,
      Double.NaN,
    )
    indexImage.foreach { index =>
      assertEquals(Some(index), maskedCube.partitioner.collect { case p: SpacePartitioner[_] => p.index })
    }
    val stitched = maskedCube.toSpatial().stitch()

    val geotiff = MultibandGeoTiff(stitched, maskedCube.metadata.crs)
    geotiff.write("applyMask.tif")

    val refFile = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/applyMaskReference.tif")
    val refTiff = GeoTiff.readMultiband(refFile.getPath)

    val mse = MergeCubesSpec.simpleMeanSquaredError(geotiff.tile.band(0), refTiff.tile.band(0))
    println("MSE = " + mse)
    assertTrue(mse < 0.1)
    print(stitched)
  }

  @Test
  def applyMaskTiled(): Unit = {
    val date = ZonedDateTime.parse("2017-01-01T00:00:00Z").plusDays(1)
    val dates = List(date)
    val extentTAP4326 = Extent(5.07, 51.215, 5.08, 51.22)

    val dataCubeContextRDD: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(
      extent = extentTAP4326,
      crs = TileLayerRDDBuilders.defaultCRS,
      dates = Some(dates)
    )

    val maskTile = OpenEOProcessesSpec.getWavyMask
    val maskRDD = buildSpatioTemporalDataCube(List(maskTile).asJava, dates.map(_.toString), Some(extentTAP4326), 2)

    // Mask should be automatically resampled and not crash.
    val maskedCube: MultibandTileLayerRDD[SpaceTimeKey] = new OpenEOProcesses().rasterMask(
      dataCubeContextRDD,
      maskRDD,
      Double.NaN,
    )
    val stitched = maskedCube.toSpatial().stitch()

    MultibandGeoTiff(stitched, maskedCube.metadata.crs).write("applyMask.tif")
    print(stitched)
  }

  private def smallTilesCube(keys: Seq[SpaceTimeKey], index: PartitionerIndex[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val tileSize = 8
    val layout = LayoutDefinition(Extent(500000, 5600000, 500000 + 128 * tileSize * 10, 5600000 + 128 * tileSize * 10), TileLayout(128, 128, tileSize, tileSize))
    val bounds = keys.map(key => KeyBounds(key, key)).reduce(_ combine _)
    val metadata = TileLayerMetadata(FloatConstantNoDataCellType, layout, layout.extent, CRS.fromEpsgCode(32631), bounds)
    val tiles = SparkContext.getOrCreate().parallelize(keys)
      .map(key => key -> MultibandTile(FloatArrayTile.fill(5.0f, tileSize, tileSize)))
      .partitionBy(SpacePartitioner(bounds)(implicitly, implicitly, index))
    ContextRDD(tiles, metadata)
  }

  /**
   * reduce_dimension(t) on a sparse cube (e.g. load_collection with polygons), followed by mask: every tile must be masked.
   * The keys are far from the origin, as in any real layout, so that the reduced index of the keys differs from their Z values.
   */
  @Test
  def maskAfterReducingTimeOfSparseCube(): Unit = {
    val dates = Seq("2025-08-01T00:00:00Z", "2025-08-02T00:00:00Z").map(ZonedDateTime.parse)
    val spatialKeys = for (col <- 100 until 108; row <- 100 until 108) yield SpatialKey(col, row)
    val keys = for (key <- spatialKeys; date <- dates) yield SpaceTimeKey(key.col, key.row, date)
    val indices = keys.map(SparseSpaceTimePartitioner.toIndex(_)).distinct.sorted.toArray
    val cube = smallTilesCube(keys, new SparseSpaceTimePartitioner(indices, theKeys = Some(keys.toArray)))

    val processes = new OpenEOProcesses()
    val reduced = processes.reduceTimeDimension(cube, TestOpenEOProcessScriptBuilder.createMax(cube.metadata.cellType), util.Collections.emptyMap())
    val mask = ContextRDD(
      SparkContext.getOrCreate().parallelize(spatialKeys).map(key => key -> MultibandTile(ByteArrayTile.fill(1.toByte, 8, 8))),
      reduced.metadata.copy(cellType = ByteConstantNoDataCellType))
    val masked = processes.rasterMask_spatial_spatial(reduced, mask, Double.NaN)

    val tiles = masked.collect()
    assertEquals(spatialKeys.toSet, tiles.map(_._1).toSet)
    val unmasked = tiles.collect { case (key, tile) if !tile.bands.forall(_.isNoDataTile) => key }
    assertTrue(unmasked.isEmpty, s"${unmasked.length} of ${tiles.length} tiles not masked: ${unmasked.sorted.mkString(", ")}")
  }

  /**
   * reduce_dimension(t) of a cube with a ByTileSpacetimePartitioner keeps the records in their partition. If the result
   * reports a partitioner, it must assign every key to the partition that the record is in; otherwise a later join or
   * cogroup with an equal partitioner is planned as a narrow dependency, and matching keys never meet.
   */
  @Test
  def reduceTimeOfByTileCubeKeepsEveryKeyInItsReportedPartition(): Unit = {
    val dates = Seq("2025-08-01T00:00:00Z", "2025-08-02T00:00:00Z").map(ZonedDateTime.parse)
    // sorted like merge_cubes sorts them: by (col, row), which is not Z order
    val spatialKeys = (for (col <- 100 until 104; row <- 100 until 104) yield SpatialKey(col, row)).sorted
    val keys = for (key <- spatialKeys; date <- dates) yield SpaceTimeKey(key.col, key.row, date)
    val cube = smallTilesCube(keys, new ByTileSpacetimePartitioner(Some(spatialKeys.toArray)))

    val reduced = new OpenEOProcesses().reduceTimeDimension(cube, TestOpenEOProcessScriptBuilder.createMax(cube.metadata.cellType), util.Collections.emptyMap())

    reduced.partitioner.foreach { partitioner =>
      val partitionOfKey = reduced.mapPartitionsWithIndex((partition, records) => records.map { case (key, _) => (key, partition) }).collect()
      val misplaced = partitionOfKey.filter { case (key, partition) => partitioner.getPartition(key) != partition }
      assertTrue(misplaced.isEmpty,
        s"${misplaced.length} of ${partitionOfKey.length} keys are not in the partition that $partitioner reports: " +
          misplaced.map { case (key, partition) => s"$key in $partition, reported ${partitioner.getPartition(key)}" }.mkString(", "))
    }
  }

  @Test
  def applyMask_spacetime_spatial(): Unit = {
    val date = "2018-05-06T00:00:00Z"

    val extent = Extent(3.4, 51.0, 3.5, 51.05)

    val selectedBands = LayerFixtures.sentinel2B04Layer

    val maskTile = new ByteConstantTile(0.toByte, 256, 256).mutable
    maskTile.set(0, 0, 0)
    maskTile.set(0, 1, 1)
    maskTile.set(0, 2, 1)

    val mask = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new Raster(new ArrayMultibandTile(Array[Tile](maskTile)),selectedBands.metadata.extent), selectedBands.metadata.tileLayout,selectedBands.metadata.crs)
                  .withContext(_.mapValues(t => MultibandTile(maskTile)))

    val maskedCube: MultibandTileLayerRDD[SpaceTimeKey] = new OpenEOProcesses().rasterMask_spacetime_spatial(selectedBands, mask, 123)
    val tiles: collection.Map[SpaceTimeKey, MultibandTile] = maskedCube.collectAsMap()

    for (tileEntry: (SpaceTimeKey, MultibandTile) <- tiles) {
      val tile = tileEntry._2.band(0)

      //get method applies a conversion to int, also nodata is converted
      val value = tile.get(0, 1)
      assertTrue(123 == value || IntConstantNoDataCellType.noDataValue == value)
      val value2 = tile.get(0, 2)
      assertTrue(123 == value || IntConstantNoDataCellType.noDataValue == value)

    }

  }

  @Test
  def aspectNorth(): Unit = {
    val tile = DoubleArrayTile.fill(1.0,128, 256).mapDouble((c: Int, r: Int, v: Double) => -c)
    val tileSize = 128
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize))

    val resultCube = new OpenEOProcesses().aspectGeneric(datacube)
    val aspectTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(0, aspectTile.getDouble(5, 5))
  }

  @Test
  def aspectEast(): Unit = {
    val tile = DoubleArrayTile.fill(1.0,128, 256).mapDouble((c: Int, r: Int, v: Double) => -r)
    val tileSize = 128
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize))

    val resultCube = new OpenEOProcesses().aspectGeneric(datacube)
    val aspectTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(3*Math.PI/2, aspectTile.getDouble(1, 0)) // border case ()
    assertEquals(3*Math.PI/2, aspectTile.getDouble(1, 1))
    assertEquals(3*Math.PI/2, aspectTile.getDouble(1, 255)) // border case ()
  }

  @Test
  def aspectSouth(): Unit = {
    val tile = DoubleArrayTile.fill(1.0,128, 256).mapDouble((c: Int, r: Int, v: Double) => c)
    val tileSize = 128
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)

    val resultCube = new OpenEOProcesses().aspectGeneric(datacube)
    val aspectTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(Math.PI, aspectTile.getDouble(1, 0)) // border case ()
    assertEquals(Math.PI, aspectTile.getDouble(1, 1))
    assertEquals(Math.PI, aspectTile.getDouble(1, 255)) // border case ()
  }

  @Test
  def aspectFlat(): Unit = {
    val tile = DoubleArrayTile.fill(1.0,128, 256)
    val tileSize = 128
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)

    val resultCube = new OpenEOProcesses().aspectGeneric(datacube)
    val aspectTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(Double.NaN, aspectTile.getDouble(1, 0)) // border case ()
    assertEquals(Double.NaN, aspectTile.getDouble(1, 1))
    assertEquals(Double.NaN, aspectTile.getDouble(1, 255)) // border case ()
  }


  @Test
  def aspectNorthWest(): Unit = {
    val tile = DoubleArrayTile.fill(1.0,128, 128).mapDouble((c: Int, r: Int, v: Double) => r-c)
    val tileSize = 128
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)

    val resultCube = new OpenEOProcesses().aspectGeneric(datacube)
    val aspectTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(Math.PI/4, aspectTile.getDouble(10, 10))
  }

  @Test
  def slopeFlat(): Unit = {
    val tile = IntArrayTile.fill(1,256, 256)
    val tileSize = 128
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    val resultCube = new OpenEOProcesses().slopeGeneric(datacube)

    val slopeTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(0, slopeTile.getDouble(1, 0)) // border case ()
    assertEquals(0, slopeTile.getDouble(1, 1))
    assertEquals(0, slopeTile.getDouble(1, 255)) // border case ()
  }

  @Test
  def slope45degrees(): Unit = {
    val tile = IntArrayTile.fill(1,1280, 1280).map((c: Int, r: Int, v: Int) => c)
    val tileSize = 256
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    val resultCube = new OpenEOProcesses().slopeGeneric(datacube)

    val slopeTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(Math.PI/4, slopeTile.getDouble(1, 1))
    assertEquals(Math.PI/4, slopeTile.getDouble(1, 255)) // border case ()
  }

  @Test
  def slope63degrees(): Unit = {
    val tile = IntArrayTile.fill(1,1280, 1280).map((c: Int, r: Int, v: Int) => 2*r)
    val tileSize = 256
    val extent = new Extent(655360,5676040,655360+1280,5676040+1280)
    val crs = geotrellis.proj4.CRS.fromEpsgCode(32631)
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    val resultCube = new OpenEOProcesses().slopeGeneric(datacube)

    val slopeTile = time{ resultCube.stitch().tile.band(0) }
    assertEquals(0.7853981633974483, slopeTile.getDouble(1, 0)) // border case ()
    assertEquals(1.1071487177940904, slopeTile.getDouble(1, 1))
    assertEquals(1.1071487177940904, slopeTile.getDouble(1, 255))
    assertEquals(1.1071487177940904, slopeTile.getDouble(1, 256))
    assertEquals(0.7853981633974483, slopeTile.getDouble(1, 1279)) // border case ()
  }

  @Test
  def slopeLatLng(): Unit = {
    val tile = IntArrayTile.fill(0,1280, 1280).map((c: Int, r: Int, v: Int) => c)
    val tileSize = 256
    val extent = new Extent(50,2,50.01,2.01)
    val crs = LatLng
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    val resultCube = new OpenEOProcesses().slopeGeneric(datacube)

    val slopeTile = time{ resultCube.stitch().tile.band(0) }

    assertEquals(0.7119409025726563, slopeTile.getDouble(1, 0)) // border case ()
    assertEquals(0.8552875527916195, slopeTile.getDouble(1, 1))
    assertEquals(0.8552875527916195, slopeTile.getDouble(1, 255))
    assertEquals(0.7119384848725089, slopeTile.getDouble(1, 1279)) // border case ()
  }

  @Test
  def convertDataType_int8(): Unit = {
    val tile = IntArrayTile.fill(0,1280, 1280).map((c: Int, r: Int, v: Int) => c)
    val tileSize = 256
    val extent = new Extent(50,2,50.01,2.01)
    val crs = LatLng
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    val resultCube = new OpenEOProcesses().convertDataTypeGeneric(datacube, "int8")

    val convertedTile = time{ resultCube.stitch().tile.band(0) }

    assertEquals(ByteConstantNoDataCellType, resultCube.metadata.cellType)
    assertEquals(1, convertedTile.get(1, 0))
    assertEquals(2, convertedTile.get(2, 5))
    assertEquals(21, convertedTile.get(277, 5)) // mod 256
  }

  @Test
  def convertDataType_unsupported(): Unit = {
    val tile = IntArrayTile.fill(0,1280, 1280).map((c: Int, r: Int, v: Int) => c)
    val tileSize = 256
    val extent = new Extent(50,2,50.01,2.01)
    val crs = LatLng
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, Raster(new ArrayMultibandTile(Array[Tile](tile)), extent), layout, crs)
    try {
      val resultCube = new OpenEOProcesses().convertDataTypeGeneric(datacube, "int33")
      fail("Should have failed with IllegalArgumentException")
    } catch {
      case e: IllegalArgumentException => assertEquals("Data type int33 is not supported", e.getMessage)
    }
  }


  @Test
  def applyMaskFFT(): Unit = {
    val tile: Tile = DoubleArrayTile.fill(1.0,1280, 1280)
    val tileSize = 256
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize))
    val kernel: Tile = DoubleArrayTile.fill(1.0,61, 61)

    val resultCube = new OpenEOProcesses().apply_kernel_spatial(datacube, kernel)

    val theResultTile = time{ resultCube.stitch().tile.band(0) }
    val expectedConvolution = time{Convolve.apply(tile, new Kernel(kernel), Option.empty, TargetCell.All)}
    assertEqual(expectedConvolution,theResultTile)
  }

  @Test
  def testGroupAndMaskByGeometry(): Unit = {
    val processes = new OpenEOProcesses

    val dates = Seq("2017-01-15T00:00:00Z","2017-01-16T00:00:00Z")
    val bands = List.fill(2)(new FloatConstantTile(100, 512, 512).asInstanceOf[Tile])

    val arrayMultibandTile = new ArrayMultibandTile(bands.toArray)
    // Chop each large tile in bands into a 16x16 array (with 32x32 pixels each).
    val tileLayout = new TileLayout(16, 16, 32, 32)

    // Create cube with (x, y, bands) dimensions.
    val cubeXYB: ContextRDD[SpatialKey, MultibandTile, TileLayerMetadata[SpatialKey]] =
      TileLayerRDDBuilders.createMultibandTileLayerRDD(
        SparkContext.getOrCreate(), arrayMultibandTile, tileLayout
      ).asInstanceOf[ContextRDD[SpatialKey, MultibandTile, TileLayerMetadata[SpatialKey]]]
    // Add time dimension.
    val times: Seq[ZonedDateTime] = dates.map(ZonedDateTime.parse(_))
    val cubeXYTB: RDD[(SpaceTimeKey, MultibandTile)] = cubeXYB.flatMap((pair: Tuple2[SpatialKey, MultibandTile]) => {
      times.map((time: ZonedDateTime) => (SpaceTimeKey(pair._1, TemporalKey(time)), pair._2))
    })
    // Combine cube with metadata to create the final datacube.
    val md: TileLayerMetadata[SpatialKey] = cubeXYB.metadata
    val bounds: Bounds[SpatialKey] = md.bounds
    val minKey: SpaceTimeKey = SpaceTimeKey.apply(bounds.get.minKey, TemporalKey(times.head))
    val maxKey: SpaceTimeKey = SpaceTimeKey.apply(bounds.get.maxKey, TemporalKey(times.last))
    val metadata: TileLayerMetadata[SpaceTimeKey] = new TileLayerMetadata[SpaceTimeKey](md.cellType, md.layout, md.extent, md.crs, new KeyBounds[SpaceTimeKey](minKey, maxKey))
    val datacube: RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = ContextRDD(cubeXYTB, metadata)

    // Datacube extent(-180.0, -89.99999, 179.99999, 89.99999).
    val projectedPolygons1 = ProjectedPolygons.fromExtent(
      new Extent(-180, -80, -156, -72), "EPSG:4326"
    )
    val projectedPolygons2 = ProjectedPolygons.fromExtent(
      new Extent(-170, -80, -130, -70), "EPSG:4326"
    )
    val projectedPolygons3 = ProjectedPolygons.fromExtent(
      new Extent(-140, -80, -100, -70), "EPSG:4326"
    )
    val projectedPolygonsTriangle = ProjectedPolygons(List(Polygon((-20.0,-70.0), (-50.0,-70.0), (-20.0, -80.0), (-20.0,-70.0))), "EPSG:4326")
    val projectedPolygons = new ProjectedPolygons(
      projectedPolygons1.polygons ++ projectedPolygons2.polygons
        ++ projectedPolygons3.polygons
        ++ projectedPolygonsTriangle.polygons,
      projectedPolygons1.crs
    )

    val groupedAndMaskedByGeometry: RDD[(MultiPolygon, Iterable[(Extent, Long, MultibandTile)])] =
      processes.groupAndMaskByGeometry(datacube, projectedPolygons, -1.0f)
    assertFalse(groupedAndMaskedByGeometry.isEmpty())

    // Check polygons.
    val polygons = groupedAndMaskedByGeometry.map(_._1).collect()
    assertNotEquals(0, polygons.length)
    assertEquals(polygons.length, projectedPolygons.polygons.length)
    for (polygon <- polygons) assert(projectedPolygons.polygons.contains(polygon))

    // Check if tiles are masked correctly
    groupedAndMaskedByGeometry.collect().foreach {
      case (polygon, tilesByDate) =>
        val numberOfDataCells = tilesByDate.head._3.band(0).toArray().count(_ > 0)
        tilesByDate.foreach(keyAndTile => {
          for (band <- keyAndTile._3.bands) {
            // Every tile in the list of dates should be masked by the same polygon.
            assertEquals(numberOfDataCells, band.toArray().count(_ > 0))
          }
        })
    }

    // Check if tiles are merged correctly.
    val resultCube: MultibandTileLayerRDD[SpaceTimeKey] = processes.mergeGroupedByGeometry(groupedAndMaskedByGeometry, datacube.metadata)

    // Compare to reference tile.
    saveRDD(resultCube.toSpatial(times.head),2, "groupByGeometry_2017-01-15_actual.tif", 6, Some(datacube.metadata.extent))
    val actualRaster = GeoTiffRasterSource("groupByGeometry_2017-01-15_actual.tif").read().get
    val referenceRaster = GeoTiffRasterSource("../testdata/org/openeo/geotrellis/OpenEOProcessesSpec/testGroupAndMaskByGeometry.tif").read().get
    assertRastersEqual(referenceRaster, actualRaster)

    // Visualize RDD.
    //val resultArray: Array[(SpaceTimeKey, MultibandTile)] = resultCube.collect()
    // val tiles: Iterable[(SpatialKey, Tile)] = resultArray.map(tile => (tile._1.spatialKey, tile._2.band(0)))
    // val fullRaster: Raster[Tile] = org.openeo.geotrellis.netcdf.NetCDFRDDWriter.ContextSeq(tiles, datacube.metadata.layout).stitch()
    // fullRaster.tile.renderPng(ColorRamps.BlueToRed).write("fullTile")
  }

  @Test
  def makeSquareTile(): Unit = {
    val tile: MultibandTile = MultibandTile( DoubleArrayTile.fill(1.0,144, 160))
    var squareTile = new OpenEOProcesses().makeSquareTile(BufferedTile(tile,new GridBounds[Int](0,16,128,144)),128,128,16,16)
    assertEquals(squareTile.cols,160)
    assertEquals(squareTile.rows,160)
    assertEquals(Double.NaN,squareTile.band(0).getDouble(4,20),0.0)
    assertEquals(1.0,squareTile.band(0).getDouble(20,4),0.0)

    squareTile = new OpenEOProcesses().makeSquareTile(BufferedTile(MultibandTile( DoubleArrayTile.fill(1.0,160, 144)),new GridBounds[Int](16,0,144,128)),128,128,16,16)
    assertEquals(squareTile.cols,160)
    assertEquals(squareTile.rows,160)
    assertEquals(1.0,squareTile.band(0).getDouble(4,20),0.0)
    assertEquals(Double.NaN,squareTile.band(0).getDouble(20,4),0.0)

    squareTile = new OpenEOProcesses().makeSquareTile(BufferedTile(MultibandTile( DoubleArrayTile.fill(1.0,160, 144)),new GridBounds[Int](16,16,144,144)),128,128,16,16)
    assertEquals(squareTile.cols,160)
    assertEquals(squareTile.rows,160)
    assertEquals(Double.NaN,squareTile.band(0).getDouble(20,150),0.0)
    assertEquals(1.0,squareTile.band(0).getDouble(20,140),0.0)
    assertEquals(1.0,squareTile.band(0).getDouble(4,20),0.0)
  }

  @Test
  def medianComposite(): Unit = {
    val withoutPartitioner = medianCompositeImpl(None)
    val sparsePartitioner = medianCompositeImpl(Some( new SparseSpaceOnlyPartitioner(Array[BigInt](0, 1, 2, 3, 4), 8)))
    val byTilePartitioner = medianCompositeImpl(Some( new ByTileSpacetimePartitioner()))
    println("withoutPartitioner:")
    withoutPartitioner.printStatus()
    println("sparsePartitioner:")
    sparsePartitioner.printStatus()
    println("byTilePartitioner:")
    byTilePartitioner.printStatus()
    // Measurements at 2022-01-18:

    // [stagesCompleted]  | no #90 fix | #90 fix
    // withoutPartitioner |      3     |    3
    // withPartitioner    |      4     |    3

    // [tasksCompleted]   | no #90 fix | #90 fix
    // withoutPartitioner |    179     |   179
    // withPartitioner    |     14     |     9

    //  Flaky assert on CI, and not important:
    // assertEquals(withoutPartitioner.getStagesCompleted, withPartitioner.getStagesCompleted)
    // might need to change threshold in the future:
    assertTrue(
      sparsePartitioner.getTasksCompleted < 15,
      "sparsePartitioner.getTasksCompleted should be smaller than 15. Actually: " + sparsePartitioner.getTasksCompleted
    )
    assertTrue(
      byTilePartitioner.getTasksCompleted < 6,
      "byTilePartitioner.getTasksCompleted should be smaller than 6. Actually: " + byTilePartitioner.getTasksCompleted
    )
  }

  def medianCompositeImpl(partitioner: Option[PartitionerIndex[SpaceTimeKey]]): GetInfoSparkListener = {
    var layer: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.sentinel2B04Layer

    if (partitioner.isDefined) {
      type K = SpaceTimeKey
      val kb: Bounds[K] = layer.metadata.getComponent[Bounds[K]]
      val p = SpacePartitioner[K](kb)(implicitly,implicitly,partitioner.get)

      val tmp = layer.partitionBy(p)
      layer = MultibandTileLayerRDD[SpaceTimeKey](tmp, layer.metadata)
    }

    val startDate = ZonedDateTime.parse("2019-01-21T00:00:00Z")
    val intervals = Range(0,20).flatMap{r => Seq(startDate.plusDays(10L*r),startDate.plusDays(10L*(r+1)))}.map(DateTimeFormatter.ISO_INSTANT.format(_))
    val labels = Range(0,20).map{r => DateTimeFormatter.ISO_INSTANT.format(startDate.plusDays(10L*r))}

    val listener = new GetInfoSparkListener()
    val rdd = new OpenEOProcesses().aggregateTemporal(layer,intervals.asJava,labels.asJava,TestOpenEOProcessScriptBuilder.createMedian(true,layer.metadata.cellType), java.util.Collections.emptyMap())

    SparkContext.getOrCreate().addSparkListener(listener)
    val resultTiles: Array[MultibandTile] = rdd.values.collect()
    SparkContext.getOrCreate().removeSparkListener(listener)

    val validTile = resultTiles.find(_ !=null).get
    val emptyTile = ArrayMultibandTile.empty(validTile.cellType,validTile.bandCount,validTile.cols,validTile.rows)
    val filledResult = resultTiles.map{t => if(t != null) t.band(0) else emptyTile.band(0)}
    GeoTiff(Raster(MultibandTile(filledResult),layer.metadata.extent),layer.metadata.crs).write("result.tiff",true)

    listener
  }


  @ParameterizedTest
  @MethodSource(Array("aggregateTemporalTestParams"))
  def aggregateTemporalTest(pixelType: PixelType, index: PartitionerIndex[SpaceTimeKey], expectedTasks:Int): Unit = {
    val outDir = "/tmp/aggregateTemporalTest/"
    Files.createDirectories(Paths.get(outDir))
    val dates: List[ZonedDateTime] = getDatesForCube()

    // Use a distinct, fully predictable pattern per observation date (instead of random
    // noise) so that both the median aggregation and the spatial statistics have an
    // exactly computable expected outcome.
    val patterns = List(XGradient, YGradient, Checkerboard, Diagonal, XGradient)
    val originalCube: MultibandTileLayerRDD[SpaceTimeKey] =
      LayerFixtures.patternedTemporalLayer(pixelType, dates = dates, patterns = patterns)
    var cube: MultibandTileLayerRDD[SpaceTimeKey] = originalCube
    if(index != null) {
      cube = cube.withContext(_.partitionBy(new SpacePartitioner[SpaceTimeKey](cube.metadata.bounds)(implicitly, implicitly, index)))
    }

    val bounds = cube.metadata.bounds

    val wrappedCube = new OpenEOProcesses().wrapCube(cube)
    wrappedCube.openEOMetadata.setBandNames(util.Arrays.asList("band_1"))
    val middleDate = SpaceTimeKey(0, 0, (bounds.get.minKey.instant + bounds.get.maxKey.instant) / 2).time

    // intervals is a list of start,end-pairs
    val intervals = List(middleDate.plusYears(-30), middleDate, middleDate, middleDate.plusYears(1000))
      .map(DateTimeFormatter.ISO_INSTANT.format(_))
    val labels = (intervals.indices.collect { case i if i % 2 == 0 => intervals(i) }).toList

    val aggregatedCube = new OpenEOProcesses().aggregateTemporal(wrappedCube,
      intervals.asJava,
      labels.asJava,
      TestOpenEOProcessScriptBuilder.createMedian(true, cube.metadata.cellType),
      java.util.Collections.emptyMap()
    )

    assertTrue(aggregatedCube.partitioner.get.isInstanceOf[SpacePartitioner[_]])
    val aggregatedIndex = aggregatedCube.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    aggregatedIndex match {
      case value: ByTileSpacetimePartitioner =>
        assertTrue(aggregatedIndex.isInstanceOf[ByTileSpacetimePartitioner])
      case value: SparseSpaceTimePartitioner =>
        //mapped to byTile Because of the small partition size in this test case
        assertTrue(aggregatedIndex.isInstanceOf[ByTileSpacetimePartitioner])
      case _ =>
        assertTrue(aggregatedIndex.isInstanceOf[ConfigurableSpaceTimePartitioner])
    }
    val listener = new GetInfoSparkListener()
    SparkContext.getOrCreate().addSparkListener(listener)
    val resultTuples: Array[(SpaceTimeKey, MultibandTile)] = aggregatedCube.collect()
    SparkContext.getOrCreate().removeSparkListener(listener)
    println(f"${listener.getTasksCompleted} vs ${expectedTasks}")
    assertTrue(listener.getTasksCompleted <= expectedTasks)

    val resultTiles: Array[MultibandTile] = resultTuples.map(_._2)
    val validTile = resultTiles.find(_ != null).get
    val emptyTile = ArrayMultibandTile.empty(validTile.cellType, validTile.bandCount, validTile.cols, validTile.rows)
    val filledResult = resultTiles.map { t => if (t != null) t.band(0) else emptyTile.band(0) }
    pixelType match {
      case PixelType.Double => assertEquals(64, validTile.band(0).cellType.bits); assertTrue(validTile.band(0).cellType.isFloatingPoint)
      case PixelType.Float => assertEquals(32, validTile.band(0).cellType.bits); assertTrue(validTile.band(0).cellType.isFloatingPoint)
      case PixelType.Int => assertEquals(32, validTile.band(0).cellType.bits); assertFalse(validTile.band(0).cellType.isFloatingPoint)
      case PixelType.Short => assertEquals(16, validTile.band(0).cellType.bits); assertFalse(validTile.band(0).cellType.isFloatingPoint)
      case PixelType.Byte => assertEquals(8, validTile.band(0).cellType.bits); assertFalse(validTile.band(0).cellType.isFloatingPoint)
      case PixelType.Bit => assertEquals(1, validTile.band(0).cellType.bits); assertFalse(validTile.band(0).cellType.isFloatingPoint)
      case _ => throw new IllegalStateException(s"pixelType $pixelType not supported")
    }

    GeoTiff(Raster(MultibandTile(filledResult), cube.metadata.extent), cube.metadata.crs)
      .write(outDir + pixelType + ".tiff", optimizedOrder = true)

    // --- Verify the median aggregation is exactly correct, pixel by pixel. ---
    // Every input pixel's value is a known deterministic function of (col, row, pattern),
    // so we can compute the expected median analytically and compare it to the actual
    // aggregation result instead of merely checking the output cell type.
    //
    // The two intervals split the 5 dates into two groups relative to middleDate:
    //  - label 1 ([middleDate-30y, middleDate)): dates strictly before middleDate
    //  - label 2 ([middleDate, middleDate+1000y)): dates on/after middleDate
    val cols = 256
    val rows = 256

    val datesWithPatterns = dates.zip(patterns)
    val patternsByLabelMillis: Map[Long, List[org.openeo.geotrellis.testutil.stac.RasterPattern]] = Map(
      ZonedDateTime.parse(labels(0)).toInstant.toEpochMilli ->
        datesWithPatterns.collect { case (d, p) if d.isBefore(middleDate) => p },
      ZonedDateTime.parse(labels(1)).toInstant.toEpochMilli ->
        datesWithPatterns.collect { case (d, p) if !d.isBefore(middleDate) => p },
    )

    // Raw (unscaled, 0-10000) pattern value, rescaled/quantized exactly the same way
    // LayerFixtures.patternedTemporalLayer did when building the input cube.
    def pixelValue(col: Int, row: Int, pattern: org.openeo.geotrellis.testutil.stac.RasterPattern): Double = {
      val raw = StacTestGenerator.patternValue(col, row, cols, rows, pattern)
      pixelType match {
        case PixelType.Bit => if (raw >= 5000.0) 1.0 else 0.0
        case PixelType.Double => 20.0 + raw / 100.0
        case PixelType.Float => (20.0 + raw / 100.0).toFloat.toDouble
        case PixelType.Int | PixelType.Short | PixelType.Byte => math.round(20.0 + raw / 100.0).toDouble
        case _ => throw new IllegalStateException(s"pixelType $pixelType not supported")
      }
    }

    def expectedMedian(labelMillis: Long, col: Int, row: Int): Double = {
      val values = patternsByLabelMillis(labelMillis).map(pixelValue(col, row, _)).sorted
      val n = values.size
      if (n % 2 == 1) values(n / 2)
      else {
        val avg = (values(n / 2 - 1) + values(n / 2)) / 2.0
        pixelType match {
          // Integral cell types truncate the averaged pair of middle values.
          case PixelType.Double | PixelType.Float => avg
          case _ => avg.toInt.toDouble
        }
      }
    }

    val delta = pixelType match {
      case PixelType.Double | PixelType.Float => 0.01
      case _ => 1e-9 // integral types: median is an exact integer, no rounding error
    }

    for {
      (key, tile) <- resultTuples
      if tile != null
    } {
      val band = tile.band(0)
      val colOffset = key.spatialKey.col * band.cols
      val rowOffset = key.spatialKey.row * band.rows
      for (localRow <- 0 until band.rows; localCol <- 0 until band.cols) {
        val globalCol = colOffset + localCol
        val globalRow = rowOffset + localRow
        if (globalCol < cols && globalRow < rows) {
          assertEquals(expectedMedian(key.instant, globalCol, globalRow), band.getDouble(localCol, localRow), delta,
            s"median mismatch at ($globalCol, $globalRow) for key $key")
        }
      }
    }

    val builder = new SparkAggregateScriptBuilder
    val emptyMap = new util.HashMap[String, Object]()
    builder.expressionEnd("min", emptyMap)
    builder.expressionEnd("max", emptyMap)
    builder.expressionEnd("mean", emptyMap)

    val geometries = ProjectedPolygons.fromExtent(originalCube.metadata.extent, originalCube.metadata.crs.toString())
    val splitPolygons = splitOverlappingPolygons(geometries.polygons.toIndexedSeq)
    // Use the original (unpartitioned) cube for this spatial-statistics check: it is
    // independent of which temporal partitioner is under test, and some partitioners
    // (e.g. a sparse partitioner scoped to a small, explicit set of spatial keys) are
    // by design only meant to expose a subset of the tiles, which would otherwise make
    // the expected min/max/mean computation below dependent on partitioner internals.
    val outDirSpacial = outDir + pixelType
    if (Files.exists(Paths.get(outDirSpacial))) FileUtils.deleteDirectory(new File(outDirSpacial))
    new AggregatePolygonProcess().aggregateSpatialGeneric(scriptBuilder = builder, datacube = originalCube, polygonsWithIndexMapping = splitPolygons,
      geometries.crs, bandCount = new OpenEOProcesses().RDDBandCount(originalCube), outDirSpacial)

    // --- Verify the spatial min/max/mean per date. ---
    // Computed directly from the materialized cube tiles rather than hardcoded constants,
    // so the assertion reflects exactly what the deterministic patterns produce.
    val samplesByDateInstant: Map[Long, Seq[Double]] = originalCube.collect().flatMap { case (key, tile) =>
      val band = tile.band(0)
      for {
        row <- 0 until band.rows
        col <- 0 until band.cols
        v = band.getDouble(col, row)
        if !isNoData(v)
      } yield key.instant -> v
    }.groupBy(_._1).view.mapValues(_.map(_._2).toSeq).toMap

    val groupedStats = parseCSV(outDirSpacial)
    for ((dateStr, stats) <- groupedStats) {
      val instant = ZonedDateTime.parse(dateStr).toInstant.toEpochMilli
      val samples = samplesByDateInstant(instant)
      val expectedStats = Seq(samples.min, samples.max, samples.sum / samples.size)
      assertEqualTimeseriesStats(Seq(expectedStats), stats, 0.01)
    }
  }

  @Test
  def applyTemporalTest(): Unit = {
    val outDir = "/tmp/aggregateTemporalTest/"
    Files.createDirectories(Paths.get(outDir))
    val pixelType = PixelType.Short
    val layer: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(pixelType,cols = 64,rows=64)
    val bounds = layer.metadata.bounds
    val middleDate = SpaceTimeKey(0, 0, (bounds.get.minKey.instant + bounds.get.maxKey.instant) / 2).time

    // intervals is a list of start,end-pairs
    val intervals = ListBuffer(middleDate.plusYears(-30), middleDate, middleDate, middleDate.plusYears(1000))
      .map(DateTimeFormatter.ISO_INSTANT.format(_))
    val labels = (intervals.indices.collect { case i if i % 2 == 0 => intervals(i) }).toList

    val resultTiles = new OpenEOProcesses().aggregateTemporal(layer,
      intervals.asJava,
      labels.asJava,
      TestOpenEOProcessScriptBuilder.createRankComposite(),
      java.util.Collections.emptyMap(),
      reduce= false
    )

    def extract(cube: MultibandTileLayerRDD[SpaceTimeKey]) = {
      cube
        .map { case (key, tile) => (key.time, tile.band(0).get(0, 0)) }
        .filter { case (time, _) => time.isBefore(middleDate) }
        .collect()
        .sortBy { case (time, _) => time.toEpochSecond }
    }
    val firstSeries = extract(resultTiles)
    val originalSeries = extract(layer)
    val max = originalSeries.map { case (_, value) => value }.max
    firstSeries.zip(originalSeries).foreach { case ((_, rankedValue), (_, originalValue)) =>
      if (originalValue == max) assertTrue(rankedValue == 1) else assertTrue(rankedValue == 0)
    }

  }

  @Test
  def transformTimeDimensionUsesMetadataBounds(): Unit = {
    val timestamp = ZonedDateTime.parse("2019-01-21T00:00:00Z")
    val layer = LayerFixtures.randomNoiseLayer(
      pixelType = PixelType.Short,
      dates = Some(List(timestamp)),
      cols = 64,
      rows = 64
    )
    val partitioned = new ContextRDD(layer.partitionBy(SpacePartitioner(layer.metadata.bounds.get)), layer.metadata)
    val lazyFailure = new ContextRDD(
      partitioned.mapPartitions[(SpaceTimeKey, MultibandTile)](
        _ => throw new IllegalStateException("RDD should stay lazy"),
        preservesPartitioning = true
      ),
      partitioned.metadata
    )

    val transformed = new OpenEOProcesses().transformTimeDimension[SpaceTimeKey](
      lazyFailure,
      timeseries => timeseries.iterator.map { case (key, tile) => key -> tile }.toMap,
      reduce = false
    )

    assertNotNull(transformed)
  }

  @Test
  def relabelTemporalTest(): Unit = {
    val pixelType = PixelType.Short
    val layer: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(pixelType,cols = 64,rows=64)

    val sourceLabels = List("2019-01-21T00:00:00Z")
    val targetLabels = List("2020-01-21T00:00:00Z")
    val relabeledLayer = new OpenEOProcesses().relabel_temporal_generic(layer, sourceLabels, targetLabels)

    assertEquals(ZonedDateTime.parse("2019-01-21T00:00:00Z"), layer.metadata.bounds.get.minKey.time)
    assertEquals(ZonedDateTime.parse("2019-01-25T00:00:00Z"), layer.metadata.bounds.get.maxKey.time)
    assertEquals(ZonedDateTime.parse("2019-01-22T00:00:00Z"), relabeledLayer.metadata.bounds.get.minKey.time)
    assertEquals(ZonedDateTime.parse("2020-01-21T00:00:00Z"), relabeledLayer.metadata.bounds.get.maxKey.time)
    assertEquals(ZonedDateTime.parse("2020-01-21T00:00:00Z").toInstant.toEpochMilli, relabeledLayer.take(1)(0)._1.instant)
  }



  @Test
  def resampleCubeSpatial_spatial():Unit = {
    val tile: Tile = DoubleArrayTile.fill(1.0,1280, 1280)
    val tileSize = 256
    val targetTileSize = 302
    val layout = new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize)
    val targetLayout = new TileLayout((0.5*(1 + tile.cols / targetTileSize)).toInt, (0.5*(1 + tile.rows / targetTileSize)).toInt, targetTileSize, targetTileSize)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), layout)

    val targetExtent = ProjectedExtent(Extent(-40,-40,40,40),LatLng).reproject(WebMercator)
    val resampled = new OpenEOProcesses().resampleCubeSpatial_spatial(datacube.withContext(_.repartition(10)),WebMercator,LayoutDefinition(targetExtent,targetLayout),ResampleMethod.DEFAULT,null)
    assertEquals(WebMercator, resampled._2.metadata.crs)
    assertEquals(302, resampled._2.metadata.tileCols)
    val stitched: Raster[MultibandTile] = resampled._2.stitch()

    val resampledBounds = resampled._2.metadata.bounds
    assertEquals(0,resampledBounds.get.minKey.col)
    assertEquals(0,resampledBounds.get.minKey.row)

  }

  @DisplayName("Test combining all bands.")
  @Test def testMapBands(): Unit = {
    val processBuilder = TestOpenEOProcessScriptBuilder.createNormalizedDifferenceProcess10AddXY
    assertEquals(FloatConstantNoDataCellType, processBuilder.getOutputCellType())
    val inputCellType = UByteConstantNoDataCellType
    val tile0 = new UByteConstantTile(3.toByte, 256, 256, inputCellType)
    val tile1 = new UByteConstantTile(1.toByte, 256, 256, inputCellType)
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(SparkContext.getOrCreate(), new ArrayMultibandTile(Array[Tile](tile0, tile1)), new TileLayout(4, 4, 64, 64))
    val withEmptyTiles = datacube.withContext{_.map((v1: Tuple2[SpatialKey, MultibandTile]) => {
      if (v1._1 == new SpatialKey(1, 0)) {
        val tile = v1._2
        new Tuple2[SpatialKey, MultibandTile](v1._1, new EmptyMultibandTile(tile.cols, tile.rows, tile.cellType, tile.bandCount))
      }
      else v1
    })}

    val ndviDatacube = new OpenEOProcesses().mapBandsGeneric[SpatialKey](withEmptyTiles, processBuilder, new util.HashMap[String, Any])
    assertEquals(FloatConstantNoDataCellType, ndviDatacube.metadata.cellType)
    val result = ndviDatacube.collectAsMap()
    val key0 = SpatialKey(0, 0)
    assertEquals(FloatConstantNoDataCellType, result(key0).cellType)
    System.out.println("result = " + result)
    assertEquals(1, result(key0).bandCount)
    val doubles = result(key0).band(0).toArrayDouble()
    assertEquals(0.5, doubles(0), 0.0)
    assertTrue(result(SpatialKey(1,0)).isInstanceOf[EmptyMultibandTile])
    assertEquals(FloatConstantNoDataCellType,result(SpatialKey(1,0)).cellType)
    // this test fails, because ndvi function doesn't really know the band count
    //assertEquals(1,result(SpatialKey(1,0)).bandCount)
  }


  @Test def testResampleSpatialEdgeCaseSinglePixelCube():Unit = {
    import geotrellis.spark._
    import geotrellis.spark.reproject._

    val layout = LayoutDefinition(RasterExtent(Extent(-120.550992, 71.82628788888888, -120.5421031111111, 71.83517677777778),32,32),32,32)
    val targetLayout = LayoutDefinition(RasterExtent(Extent(585180.0, 7971640.0, 585820.0, 7972280.0),32,32),32,32)
    val extent = Extent(-120.550992, 71.834899, -120.550792, 71.835099)
    val cube: TileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createTileLayerRDD(OpenEOProcessesSpec.sc,ByteArrayTile.fill(1,32,32),layout.tileLayout,LatLng)

    val utm = CRS.fromEpsgCode(32610)

    val badMetadata = cube.metadata.copy(crs = LatLng, extent = extent,layout = layout)
    val result = org.openeo.geotrellis.reproject.TileRDDReproject(ContextRDD(cube,badMetadata), utm, Right(targetLayout), 16,Reproject.Options.DEFAULT,None)
    //should not throw an error
    val resultMetadata = result._2.metadata
    assertEquals(targetLayout,resultMetadata.layout)
    assertEquals(utm, resultMetadata.crs)


  }

  @Test def testSparseSpaceTimePartitionerSameSizeAligned():Unit = {
    val time = ZonedDateTime.now()
    val dataExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val dataLayout = LayoutDefinition(GridExtent[Long](extent=dataExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val dataKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val dataTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,dataLayout,dataExtent,CRS.fromEpsgCode(32632),dataKeyBound)

    val targetExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val targetLayout = LayoutDefinition(GridExtent[Long](extent=targetExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val targetKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val targetTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,targetLayout,targetExtent,CRS.fromEpsgCode(32632),targetKeyBound)
    val keys = Some(Array(SpaceTimeKey(0,0,time),SpaceTimeKey(0,2,time),SpaceTimeKey(1,0,time),SpaceTimeKey(2,1,time),SpaceTimeKey(4,4,time)))

    val result = new OpenEOProcesses().transformSparseSpaceTimePartition(keys,dataTileLayerMetadata,targetTileLayerMetadata,8)
    assertEquals(5,result.get.theKeys.get.length)
    val resultKeys = result.get.theKeys.get
    keys.get.foreach(expected =>{
      assert(resultKeys.contains(expected))
    })

  }

  @Test def testSparseSpaceTimePartitionerSameSize():Unit = {
    val time = ZonedDateTime.now()
    val dataExtent = Extent(xmin=708040.0, ymin=9891560.0, xmax=805320.0, ymax=9983720.0)
    val dataLayout = LayoutDefinition(GridExtent[Long](extent=dataExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val dataKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val dataTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,dataLayout,dataExtent,CRS.fromEpsgCode(32632),dataKeyBound)

    val targetExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val targetLayout = LayoutDefinition(GridExtent[Long](extent=targetExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val targetKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val targetTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,targetLayout,targetExtent,CRS.fromEpsgCode(32632),targetKeyBound)
    val spaceTimeKeys = Some(Array(SpaceTimeKey(0,0,time),SpaceTimeKey(0,2,time),SpaceTimeKey(1,0,time),SpaceTimeKey(4,4,time)))

    val result = new OpenEOProcesses().transformSparseSpaceTimePartition(spaceTimeKeys,dataTileLayerMetadata,targetTileLayerMetadata,8)
    assertEquals(14,result.get.theKeys.get.length)
    val expectedKeys = Array(
      SpaceTimeKey(0,0,time),SpaceTimeKey(-1,0,time),SpaceTimeKey(0,-1,time),SpaceTimeKey(-1,-1,time),
      SpaceTimeKey(0,2,time),SpaceTimeKey(-1,2,time),SpaceTimeKey(0,1,time),SpaceTimeKey(-1,1,time),
      SpaceTimeKey(1,0,time),SpaceTimeKey(1,-1,time),
      SpaceTimeKey(4,4,time),SpaceTimeKey(3,4,time),SpaceTimeKey(4,3,time),SpaceTimeKey(3,3,time))
    val resultKeys = result.get.theKeys.get
    expectedKeys.foreach(expected =>{
      assert(resultKeys.contains(expected))
    })
  }

  @Test def testSparseSpaceTimePartitionerDifferentSizeAligned():Unit = {
    val time = ZonedDateTime.now()
    val dataExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val dataLayout = LayoutDefinition(GridExtent[Long](extent=dataExtent,cellSize= CellSize(20.0,20.0)),73,69)
    val dataKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val dataTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,dataLayout,dataExtent,CRS.fromEpsgCode(32632),dataKeyBound)

    val targetExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val targetLayout = LayoutDefinition(GridExtent[Long](extent=targetExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val targetKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val targetTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,targetLayout,targetExtent,CRS.fromEpsgCode(32632),targetKeyBound)
    val keys = Some(Array(SpaceTimeKey(0,0,time),SpaceTimeKey(0,2,time),SpaceTimeKey(1,0,time),SpaceTimeKey(2,1,time),SpaceTimeKey(4,4,time)))

    val result = new OpenEOProcesses().transformSparseSpaceTimePartition(keys,dataTileLayerMetadata,targetTileLayerMetadata,8)
    assertEquals(20,result.get.theKeys.get.length)
    val expectedKeys = Array(
      SpaceTimeKey(0,0,time),SpaceTimeKey(1,0,time),SpaceTimeKey(0,1,time),SpaceTimeKey(1,1,time),
      SpaceTimeKey(0,4,time),SpaceTimeKey(1,4,time),SpaceTimeKey(0,5,time),SpaceTimeKey(1,5,time),
      SpaceTimeKey(2,0,time),SpaceTimeKey(3,0,time),SpaceTimeKey(2,1,time),SpaceTimeKey(3,1,time),
      SpaceTimeKey(8,8,time),SpaceTimeKey(9,8,time),SpaceTimeKey(8,9,time),SpaceTimeKey(9,9,time))
    val resultKeys = result.get.theKeys.get
    expectedKeys.foreach(expected =>{
      assert(resultKeys.contains(expected))
    })

  }

  @Test
  def testSparseSpaceTimePartitionerDifferentSize():Unit = {
    val time = ZonedDateTime.now()
    val dataExtent = Extent(xmin=708040.0, ymin=9891560.0, xmax=805320.0, ymax=9983720.0)
    val dataLayout = LayoutDefinition(GridExtent[Long](extent=dataExtent,cellSize= CellSize(20.0,20.0)),73,69)
    val dataKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val dataTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,dataLayout,dataExtent,CRS.fromEpsgCode(32632),dataKeyBound)

    val targetExtent = Extent(708050.0, 9895390.0, 801490.0, 9983710.0)
    val targetLayout = LayoutDefinition(GridExtent[Long](extent=targetExtent,cellSize= CellSize(10.0,10.0)),73,69)
    val targetKeyBound = KeyBounds(SpaceTimeKey(1, 1, time), SpaceTimeKey(256, 256, time))
    val targetTileLayerMetadata = TileLayerMetadata(IntConstantNoDataCellType,targetLayout,targetExtent,CRS.fromEpsgCode(32632),targetKeyBound)
    val spaceTimeKeys = Some(Array(SpaceTimeKey(0,0,time),SpaceTimeKey(0,2,time),SpaceTimeKey(1,0,time),SpaceTimeKey(4,4,time)))

    val result = new OpenEOProcesses().transformSparseSpaceTimePartition(spaceTimeKeys,dataTileLayerMetadata,targetTileLayerMetadata,8)
    assertEquals(33,result.get.theKeys.get.length)
    val expectedKeys = Array(
      SpaceTimeKey(0,0,time),SpaceTimeKey(1,0,time),SpaceTimeKey(0,1,time),SpaceTimeKey(1,1,time),SpaceTimeKey(0,-1,time),SpaceTimeKey(1,-1,time),SpaceTimeKey(-1,0,time),SpaceTimeKey(-1,1,time),SpaceTimeKey(-1,-1,time),
      SpaceTimeKey(0,4,time),SpaceTimeKey(1,4,time),SpaceTimeKey(0,5,time),SpaceTimeKey(1,5,time),SpaceTimeKey(0,3,time),SpaceTimeKey(1,3,time),SpaceTimeKey(-1,4,time),SpaceTimeKey(-1,5,time),SpaceTimeKey(-1,3,time),
      SpaceTimeKey(2,0,time),SpaceTimeKey(3,0,time),SpaceTimeKey(2,1,time),SpaceTimeKey(3,1,time),SpaceTimeKey(2,-1,time),SpaceTimeKey(3,-1,time),
      SpaceTimeKey(8,8,time),SpaceTimeKey(9,8,time),SpaceTimeKey(8,9,time),SpaceTimeKey(9,9,time),SpaceTimeKey(8,7,time),SpaceTimeKey(9,7,time),SpaceTimeKey(7,8,time),SpaceTimeKey(7,9,time),SpaceTimeKey(7,7,time))
    val resultKeys = result.get.theKeys.get
    expectedKeys.foreach(expected =>{
      assert(resultKeys.contains(expected))
    })
  }

  @Test
  def testResampleCubeSpatial_spacetime(@TempDir tempDir: Path): Unit = {
    val datacube = lowResCube
    assertEquals(0.1, datacube.metadata.cellwidth, 1e-6)
    assertEquals(0.1, datacube.metadata.cellheight, 1e-6)
    assertEquals(LatLng, datacube.metadata.crs)

    val highResMetadata = upsampleSpatially(datacube.metadata)

    val (_, resampled) = new OpenEOProcesses().resampleCubeSpatial_spacetime(datacube, highResMetadata.crs, highResMetadata.layout, NearestNeighbor, partitioner = null)
    saveRDDTemporal(resampled, tempDir.toString) // otherwise eventually throws java.lang.OutOfMemoryError: Java heap space
    // upsampling must not multiply the number of partitions with the number of tiles
    assertTrue(resampled.partitions.length <= 16, s"${resampled.partitions.length} partitions")

    val outputFiles = Files.list(tempDir).toScala(Vector)
    val tiffFiles = outputFiles.filter(_.getFileName.toString endsWith ".tif")
    assertTrue(tiffFiles.nonEmpty, s"no .tif files found between $outputFiles")

    for (tiffFile <- tiffFiles) {
      val geoTiff = MultibandGeoTiff(tiffFile.toString)
      assertEquals(CellSize(30, 30), geoTiff.cellSize)
      assertTrue(geoTiff.projectedExtent.reproject(LatLng).equalsExact(lowResCube.metadata.extent, 1e-3))
    }
  }

  @Test
  def testResampleCubeSpatial(): Unit = {
    implicit val sc = OpenEOProcessesSpec.sc

    val lowResData = lowResCube

    val highResMetadata = upsampleSpatially(lowResData.metadata)
    val highResTarget = ContextRDD(sc.emptyRDD[(SpaceTimeKey, MultibandTile)], highResMetadata)

    val (_, resampled) = new OpenEOProcesses().resampleCubeSpatial(lowResData, highResTarget, method = NearestNeighbor)
    resampled foreach { _ => } // otherwise eventually throws java.lang.OutOfMemoryError: Java heap space
  }

  @Test
  def testResampleCubeSpatial_spatial(): Unit = {
    val lowResData = lowResCube

    val highResMetadata = upsampleSpatially(lowResData.metadata)

    val (_, resampled) = new OpenEOProcesses().resampleCubeSpatial_spatial(lowResData.toSpatial(), highResMetadata.crs, highResMetadata.layout, method = NearestNeighbor, partitioner = null)
    resampled foreach { _ => }
  }

  private def lowResCube: MultibandTileLayerRDD[SpaceTimeKey] = {
    val factory = LayerFixtures.STACCOGCollection()

    val extent = Extent(-162.2501, 70.1839, -161.2879, 70.3401)
    val latlon = CRS.fromName("EPSG:4326")
    val projected_polygons_native_crs = ProjectedPolygons.fromExtent(extent, latlon.toString())

    val dataCubeParameters = FileLayerProviderTest.datacubeParams(projected_polygons_native_crs, resampleMethod = null)

    val (_, cube) = factory.datacube_seq(
      projected_polygons_native_crs, "2020-07-01T00:00:00Z", "2020-09-01T00:00:00Z", util.Collections.emptyMap(), "",
      dataCubeParameters
    ).head

    cube
  }

  private def upsampleSpatially[K: SpatialComponent](lowResMetadata: TileLayerMetadata[K]): TileLayerMetadata[K] = {
    val highResCellSize = CellSize(30, 30)
    val highResCrs = WebMercator
    val tileSize = 64

    val highResGridExtent = GridExtent[Long](lowResMetadata.extent.reproject(lowResMetadata.crs, highResCrs), highResCellSize)
    val layoutDefinition = LayoutDefinition(highResGridExtent, tileSize)

    val keyBounds: Bounds[K] = lowResMetadata.bounds.flatMap(keyBounds => keyBounds.rekey(lowResMetadata.layout, layoutDefinition))

    TileLayerMetadata[K](lowResMetadata.cellType, layoutDefinition, layoutDefinition.extent, highResCrs, keyBounds)
  }

  @Test
  def testPredictONNXSpatial(): Unit = {
    val layoutCols = 2
    val layoutRows = 1
    val tileSize = 256

    def runONNX(path: String, tile: ArrayMultibandTile, expectedBands: Seq[Array[Int]], expectedType: CellType, expectedNBands:Int=1): Unit = {
      val model =
        if (path.startsWith("http")) path
        else if (path.startsWith("../")) path
        else getClass.getResource(path).getPath
      val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, tile, new TileLayout(layoutCols, layoutRows, tile.cols/layoutCols, tile.rows/layoutRows))
      val resultCube = onnx.predictONNXModel(datacube,model)
      assertEquals(expectedType, resultCube.metadata.cellType)
      val theResultTile = resultCube.stitch().tile
      assertEquals(expectedNBands,theResultTile.bandCount)
      (0 until expectedNBands).foreach {n =>
        assertArrayEquals(expectedBands(n), theResultTile.band(n).toArray())
      }
    }
    // test where the ONNX model doubles the values
    val tileFloat = (i:Float) => FloatArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    val resultArray = (i:Int) =>  Array.fill(layoutCols * tileSize * layoutRows * tileSize)(i)
    runONNX("/org/openeo/geotrellis/onnx/test_model_float.onnx",
      new ArrayMultibandTile(Array(tileFloat(1))),
      Seq(resultArray(2)), FloatConstantNoDataCellType
    )
    val tileDouble = (i:Double) =>  DoubleArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_double.onnx",
      new ArrayMultibandTile(Array(tileDouble(2))),
      Seq(resultArray(4)), DoubleConstantNoDataCellType
    )
    val tileInt = (i:Int) => IntArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_int.onnx",
      new ArrayMultibandTile(Array(tileInt(5))),
      Seq(resultArray(10)), IntConstantNoDataCellType
    )
    val tileShort = (i:Short) => ShortArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_short.onnx",
      new ArrayMultibandTile(Array(tileShort(4))),
      Seq(resultArray(8)), ShortConstantNoDataCellType
    )
    // test where the ONNX model sums the values of the bands
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_float.onnx",
      new ArrayMultibandTile(Array[Tile](tileFloat(1),tileFloat(2),tileFloat(3))),
      Seq(resultArray(6)),FloatConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_double.onnx",
      new ArrayMultibandTile(Array[Tile](tileDouble(1),tileDouble(1),tileDouble(2))),
      Seq(resultArray(4)),DoubleConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_int.onnx",
      new ArrayMultibandTile(Array[Tile](tileInt(3),tileInt(5),tileInt(7))),
      Seq(resultArray(15)),IntConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_short.onnx",
      new ArrayMultibandTile(Array[Tile](tileShort(10),tileShort(1),tileShort(15))),
      Seq(resultArray(26)),ShortConstantNoDataCellType
    )
    // test where the ONNX model reorganize bands from [0,1,2] to [2,0]
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_float.onnx",
      new ArrayMultibandTile(Array[Tile](tileFloat(1),tileFloat(2),tileFloat(3))),
      Seq(resultArray(3),resultArray(1)),FloatConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_double.onnx",
      new ArrayMultibandTile(Array[Tile](tileDouble(1),tileDouble(2),tileDouble(3))),
      Seq(resultArray(3),resultArray(1)),DoubleConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_int.onnx",
      new ArrayMultibandTile(Array[Tile](tileInt(1),tileInt(2),tileInt(3))),
      Seq(resultArray(3),resultArray(1)),IntConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_short.onnx",
      new ArrayMultibandTile(Array[Tile](tileShort(1),tileShort(2),tileShort(3))),
      Seq(resultArray(3),resultArray(1)),ShortConstantNoDataCellType, 2
    )
    // test download model
    runONNX("../testdata/org/openeo/geotrellis/OpenEOProcessesSpec/test_model.onnx",
      new ArrayMultibandTile(Array(tileFloat(4))),
      Seq(resultArray(0)), FloatConstantNoDataCellType
    )
    val biggerTileSize = 512
    val biggerTileFloat = (i: Float) => FloatArrayTile.fill(i, layoutCols * biggerTileSize, layoutRows * biggerTileSize)
    val biggerResultArray = (i: Int) => Array.fill(layoutCols * biggerTileSize * layoutRows * biggerTileSize)(i)
    runONNX("/org/openeo/geotrellis/onnx/test_model_float.onnx",
      new ArrayMultibandTile(Array(biggerTileFloat(1))),
      Seq(biggerResultArray(2)), FloatConstantNoDataCellType
    )

  }

  @Test
  def testPredictONNXTemporal(): Unit = {
    val date = ZonedDateTime.parse("2017-01-01T00:00:00Z").plusDays(1)
    val layoutCols = 2
    val layoutRows = 1
    val tileSize = 256

    val datacubeOneBand = (tile:Tile, tileSize: Int) => TileLayerRDDBuilders
      .createSpaceTimeTileLayerRDD(Seq((tile, date)), TileLayout(layoutCols, layoutRows, tileSize, tileSize),
        tile.cellType)(OpenEOProcessesSpec.sc)
      .withContext(_.mapValues(MultibandTile(_)))

    val datacubeThreeBands = (tile: Tile, mul: Seq[Int]) => TileLayerRDDBuilders
      .createSpaceTimeTileLayerRDD(Seq((tile, date)), TileLayout(layoutCols, layoutRows, tileSize, tileSize),
        tile.cellType)(OpenEOProcessesSpec.sc)
      .withContext(_.mapValues(x => MultibandTile(x.map(_*mul(0)),x.map(_*mul(1)),x.map(_*mul(2)))))

    def runONNX(path: String, datacube:  MultibandTileLayerRDD[SpaceTimeKey], expectedBands: Seq[Array[Int]], expectedType: CellType, expectedNBands:Int=1): Unit = {
      val model =
        if (path.startsWith("http")) path
        else if (path.startsWith("../testdata/")) new File(path).getAbsolutePath
        else getClass.getResource(path).getPath
      val resultCube = onnx.predictONNXModel(datacube,model)
      assertEquals(expectedType, resultCube.metadata.cellType)

      val results = resultCube.toSpatial(date)
      val theResultTile = results.stitch().tile
      assertEquals(expectedNBands,theResultTile.bandCount)
      (0 until expectedNBands).foreach {n =>
        assertArrayEquals(expectedBands(n), theResultTile.band(n).toArray())
      }
    }
    val resultArray = (i:Int) =>  Array.fill(layoutCols * tileSize * layoutRows * tileSize)(i)

    // test where the ONNX model doubles the values
    val tileFloat = (i:Float) => FloatArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_float.onnx",
      datacubeOneBand(tileFloat(1), tileSize),
      Seq(resultArray(2)), FloatConstantNoDataCellType
    )
    val tileDouble = (i:Double) =>  DoubleArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_double.onnx",
      datacubeOneBand(tileDouble(2), tileSize),
      Seq(resultArray(4)), DoubleConstantNoDataCellType
    )
    val tileInt = (i:Int) => IntArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_int.onnx",
      datacubeOneBand(tileInt(5), tileSize),
      Seq(resultArray(10)), IntConstantNoDataCellType
    )
    val tileShort = (i:Short) => ShortArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    runONNX("/org/openeo/geotrellis/onnx/test_model_short.onnx",
      datacubeOneBand(tileShort(4), tileSize),
      Seq(resultArray(8)), ShortConstantNoDataCellType
    )
    // test where the ONNX model sums the values of the bands
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_float.onnx",
      datacubeThreeBands(tileFloat(1), Seq(1,2,3)),
      Seq(resultArray(6)),FloatConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_double.onnx",
      datacubeThreeBands(tileDouble(1), Seq(1,1,2)),
      Seq(resultArray(4)),DoubleConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_int.onnx",
      datacubeThreeBands(tileInt(1), Seq(3,5,7)),
      Seq(resultArray(15)),IntConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_short.onnx",
      datacubeThreeBands(tileShort(1), Seq(10,1,15)),
      Seq(resultArray(26)),ShortConstantNoDataCellType
    )
    // test where the ONNX model reorganize bands from [0,1,2] to [2,0]
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_float.onnx",
      datacubeThreeBands(tileFloat(1), Seq(1,2,3)),
      Seq(resultArray(3),resultArray(1)),FloatConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_double.onnx",
        datacubeThreeBands(tileDouble(1),Seq(1,2,3)),
      Seq(resultArray(3),resultArray(1)),DoubleConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_int.onnx",
          datacubeThreeBands(tileInt(1),Seq(1,2,3)),
      Seq(resultArray(3),resultArray(1)),IntConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_short.onnx",
            datacubeThreeBands(tileShort(1),Seq(1,2,3)),
      Seq(resultArray(3),resultArray(1)),ShortConstantNoDataCellType, 2
    )
    // test download model
    runONNX("../testdata/org/openeo/geotrellis/OpenEOProcessesSpec/test_model.onnx",
      datacubeOneBand(tileFloat(4), tileSize),
      Seq(resultArray(0)), FloatConstantNoDataCellType
    )
    val biggerTileSize = 512
    val biggerTileFloat = (i: Float) => FloatArrayTile.fill(i, layoutCols * biggerTileSize, layoutRows * biggerTileSize)
    val biggerResultArray = (i: Int) => Array.fill(layoutCols * biggerTileSize * layoutRows * biggerTileSize)(i)
    runONNX("/org/openeo/geotrellis/onnx/test_model_float.onnx",
      datacubeOneBand(biggerTileFloat(1), biggerTileSize),
      Seq(biggerResultArray(2)), FloatConstantNoDataCellType
    )
  }

  @Test
  def testPredictONNXSpatialSTAC(): Unit = {
    val layoutCols = 6
    val layoutRows = 3
    val tileSize = 256

    def runONNX(path: String, tile: ArrayMultibandTile, expectedBands: Seq[Array[Int]], expectedType: CellType, expectedNBands:Int=1): Unit = {
      val modelPath = getClass.getResource(path)
      val modelAsString = IOUtils.toString(modelPath, "UTF-8")
      val modelAsMap = new ObjectMapper().readValue(modelAsString, classOf[util.Map[String, Any]])
      val modelAsJson = new ObjectMapper().writeValueAsString(modelAsMap)

      val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, tile, new TileLayout(layoutCols, layoutRows, tile.cols/layoutCols, tile.rows/layoutRows))
      val resultCube = onnx.predictONNXSTAC(datacube,modelAsJson)
      assertEquals(expectedType, resultCube.metadata.cellType)
      val theResultTile = resultCube.stitch().tile
      assertEquals(expectedNBands,theResultTile.bandCount)
      (0 until expectedNBands).foreach {n =>
        assertArrayEquals(expectedBands(n), theResultTile.band(n).toArray())
      }
      val resultCubeFile = onnx.predictONNXSTACFile(datacube, modelPath.toString)
      assertEquals(expectedType, resultCubeFile.metadata.cellType)
      val theResultTileFile = resultCubeFile.stitch().tile
      assertEquals(expectedNBands,theResultTileFile.bandCount)
      (0 until expectedNBands).foreach {n =>
        assertArrayEquals(expectedBands(n), theResultTileFile.band(n).toArray())
      }
    }
    val tileFloat = (i:Float) => FloatArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    val tileDouble = (i:Double) =>  DoubleArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    val tileInt = (i:Int) => IntArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    val tileShort = (i:Short) => ShortArrayTile.fill(i,layoutCols * tileSize, layoutRows * tileSize)
    def resultArray(i:Int, ts:Int = 256): Array[Int] = {Array.fill(layoutCols * ts * layoutRows * ts)(i)}



    // test where the ONNX model doubles the values
    runONNX("/org/openeo/geotrellis/onnx/test_model_float.json",
      new ArrayMultibandTile(Array(tileFloat(1))),
      Seq(resultArray(2)), FloatConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_double.json",
      new ArrayMultibandTile(Array(tileDouble(2))),
      Seq(resultArray(4)), DoubleConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_int.json",
      new ArrayMultibandTile(Array(tileInt(5))),
      Seq(resultArray(10)), IntConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_short.json",
      new ArrayMultibandTile(Array(tileShort(4))),
      Seq(resultArray(8)), ShortConstantNoDataCellType
    )
    // test where the ONNX model sums the values of the bands
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_float.json",
      new ArrayMultibandTile(Array[Tile](tileFloat(1),tileFloat(2),tileFloat(3))),
      Seq(resultArray(6)),FloatConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_double.json",
      new ArrayMultibandTile(Array[Tile](tileDouble(1),tileDouble(1),tileDouble(2))),
      Seq(resultArray(4)),DoubleConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_int.json",
      new ArrayMultibandTile(Array[Tile](tileInt(3),tileInt(5),tileInt(7))),
      Seq(resultArray(15)),IntConstantNoDataCellType
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_sum_short.json",
      new ArrayMultibandTile(Array[Tile](tileShort(10),tileShort(1),tileShort(15))),
      Seq(resultArray(26)),ShortConstantNoDataCellType
    )
    // test where the ONNX model reorganize bands from [0,1,2] to [2,0]
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_float.json",
      new ArrayMultibandTile(Array[Tile](tileFloat(1),tileFloat(2),tileFloat(3))),
      Seq(resultArray(3),resultArray(1)),FloatConstantNoDataCellType, 2
    )

    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_double.json",
      new ArrayMultibandTile(Array(tileDouble(1),tileDouble(2),tileDouble(3))),
      Seq(resultArray(3),resultArray(1)), DoubleConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_int.json",
      new ArrayMultibandTile(Array[Tile](tileInt(1),tileInt(2),tileInt(3))),
      Seq(resultArray(3),resultArray(1)),IntConstantNoDataCellType, 2
    )
    runONNX("/org/openeo/geotrellis/onnx/test_model_gather_short.json",
      new ArrayMultibandTile(Array[Tile](tileShort(1),tileShort(2),tileShort(3))),
      Seq(resultArray(3),resultArray(1)),ShortConstantNoDataCellType, 2
    )

    // test where the ONNX model is downloaded and sums the values of the bands
    val tileSizeSmall = 4
    val tileDoubleSmall = (i:Float) => DoubleArrayTile.fill(i,layoutCols * tileSizeSmall, layoutRows * tileSizeSmall)
    runONNX("/org/openeo/geotrellis/onnx/testModelSumStac.json",
      new ArrayMultibandTile(Array(tileDoubleSmall(1),tileDoubleSmall(1),tileDoubleSmall(1))),
      Seq(resultArray(3, tileSizeSmall)), DoubleConstantNoDataCellType
    )

    runONNX("/org/openeo/geotrellis/onnx/roadMapSegmentationSTAC.json",
      new ArrayMultibandTile(Array(tileFloat(1),tileFloat(1),tileFloat(1))),
      Seq(resultArray(0, 4),resultArray(-11, 4),resultArray(3, 4),resultArray(1, 4),resultArray(9, 4),resultArray(-5, 4),resultArray(1, 4),resultArray(2, 4),resultArray(-2, 4),resultArray(-7, 4)), FloatConstantNoDataCellType, 10
    )

  }

  @Test
  def testApplyKernel():Unit = {
    val tile: Tile = DoubleArrayTile.apply(Array.fill(1280*1280){math.random()},1280, 1280)
    val tileSize = 256
    val datacube = TileLayerRDDBuilders.createMultibandTileLayerRDD(OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), new TileLayout(1 + tile.cols / tileSize, 1 + tile.rows / tileSize, tileSize, tileSize))
    val s: Int = 19
    var array = Array.fill(s*s){math.random()}
    val kernel = DoubleArrayTile.apply(array,s,s)


    val resultCube = new OpenEOProcesses().apply_kernel_spatial(datacube, kernel)

    val theResultTile = time{ resultCube.stitch().tile.band(0) }
    val expectedConvolution = time{Convolve.apply(tile, new Kernel(kernel), Option.empty, TargetCell.All)}
    assertEqual(expectedConvolution,theResultTile)
  }

  @Test
  def testRetilePartitionerSpaceTimeKey(): Unit = {
    // Create a cube with 256x256 tiles and retile to 512x512: the result should have a SpacePartitioner
    // with a ConfigurableSpaceTimePartitioner whose indexReduction matches the target tile memory budget.
    val tileSize = 256
    val targetSize = 512

    val processes = new OpenEOProcesses()
    val cube = processes.wrapCube( LayerFixtures.randomNoiseLayer(PixelType.Float, cols = tileSize, rows = tileSize))
    cube.openEOMetadata.setBandNames(util.Arrays.asList("band1"))

    val retiled = processes.retileGeneric(cube, targetSize, targetSize, 0, 0)

    assertEquals(targetSize, retiled.metadata.tileCols)
    assertEquals(targetSize, retiled.metadata.tileRows)

    // Verify a SpacePartitioner with ConfigurableSpaceTimePartitioner is used
    assertTrue(retiled.partitioner.isDefined, "Partitioner should be defined")
    assertTrue(retiled.partitioner.get.isInstanceOf[SpacePartitioner[_]],
      s"Expected SpacePartitioner[SpaceTimeKey], got ${retiled.partitioner.get.getClass.getSimpleName}")
    val idx = retiled.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    assertTrue(idx.isInstanceOf[ConfigurableSpaceTimePartitioner],
      s"Expected ConfigurableSpaceTimePartitioner, got ${idx.getClass.getSimpleName}")
    assertEquals(9, idx.asInstanceOf[ConfigurableSpaceTimePartitioner].indexReduction,
      "Expected indexReduction of 9 for 512x512 tiles with Float32 and no overlap")
  }

  @Test
  def testRetilePartitionerSpatialKey(): Unit = {
    // Create a spatial-key cube with 256x256 tiles and retile to 512x512
    val tileSize = 256
    val targetSize = 512
    val tile = FloatArrayTile.fill(1.0f, tileSize, tileSize)
    val layer = TileLayerRDDBuilders.createMultibandTileLayerRDD(
      OpenEOProcessesSpec.sc, new ArrayMultibandTile(Array[Tile](tile)), new TileLayout(4, 4, tileSize, tileSize))

    val retiled = new OpenEOProcesses().retileGeneric(layer, targetSize, targetSize, 0, 0)

    assertEquals(targetSize, retiled.metadata.tileCols)
    assertEquals(targetSize, retiled.metadata.tileRows)

    // Verify a SpacePartitioner with ConfigurableSpatialPartitioner is used
    assertTrue(retiled.partitioner.isDefined, "Partitioner should be defined")
    assertTrue(retiled.partitioner.get.isInstanceOf[SpacePartitioner[_]],
      s"Expected SpacePartitioner[SpatialKey], got ${retiled.partitioner.get.getClass.getSimpleName}")
    val idx = retiled.partitioner.get.asInstanceOf[SpacePartitioner[SpatialKey]].index
    assertTrue(idx.isInstanceOf[ConfigurableSpatialPartitionerReduceZ],
      s"Expected ConfigurableSpatialPartitionerReduceZ, got ${idx.getClass.getSimpleName}")
  }

  @Test
  def testRetilePartitionerWithOverlap(): Unit = {
    // Overlap should be factored into the memory estimation (effective tile = sizeX+2*overlapX)
    val tileSize = 256
    val targetSize = 256
    val overlapSize = 16
    val layer: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(
      PixelType.Float, cols = tileSize, rows = tileSize)

    val retiledNoOverlap = new OpenEOProcesses().retileGeneric(layer, targetSize, targetSize, 0, 0)
    val retiledWithOverlap = new OpenEOProcesses().retileGeneric(layer, targetSize, targetSize, overlapSize, overlapSize)

    // Both should use a SpacePartitioner; with larger effective tiles (overlap),
    // indexReduction should be <= the no-overlap case (fewer tiles per partition)
    val idxNoOverlap = retiledNoOverlap.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.asInstanceOf[ConfigurableSpaceTimePartitioner]
    val idxWithOverlap = retiledWithOverlap.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.asInstanceOf[ConfigurableSpaceTimePartitioner]
    assertTrue(idxWithOverlap.indexReduction <= idxNoOverlap.indexReduction,
      s"Overlap should not increase indexReduction: ${idxWithOverlap.indexReduction} <= ${idxNoOverlap.indexReduction}")
  }

  @Test
  def testByTileSpacetimePartitionerIndexReduction(): Unit = {
    val t1 = ZonedDateTime.parse("2024-06-20T00:00:00Z")
    val t2 = ZonedDateTime.parse("2024-07-04T00:00:00Z")
    val bounds = KeyBounds(SpaceTimeKey(0, 17, t1), SpaceTimeKey(212, 192, t2))

    val unreduced = new ByTileSpacetimePartitioner()
    val reduced = new ByTileSpacetimePartitioner(indexReduction = 5)
    val unreducedPartitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly, implicitly, unreduced)
    val reducedPartitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly, implicitly, reduced)

    assertTrue(unreducedPartitioner.numPartitions > 30000,
      s"Expected unreduced Belgium bounds to have >30k partitions, got ${unreducedPartitioner.numPartitions}")
    assertTrue(reducedPartitioner.numPartitions < 1500,
      s"Expected indexReduction=5 to shrink partitions below 1500, got ${reducedPartitioner.numPartitions}")

    val ranges = reduced.indexRanges((bounds.minKey, bounds.maxKey))
    assertTrue(ranges.zip(ranges.tail).forall { case ((_, prevEnd), (nextStart, _)) => prevEnd + 1 < nextStart },
      "Reduced indexRanges must be strictly sorted and non-overlapping/coalesced")

    for (col <- Seq(0, 1, 50, 212); row <- Seq(17, 18, 100, 192)) {
      val p1 = reducedPartitioner.getPartition(SpaceTimeKey(col, row, t1))
      val p2 = reducedPartitioner.getPartition(SpaceTimeKey(col, row, t2))
      assertEquals(p1, p2, s"All timestamps for SpatialKey($col, $row) must land in the same partition")
      assertTrue(p1 >= 0 && p1 < reducedPartitioner.numPartitions)
    }
  }

  @Test
  def testComputeByTileIndexReduction(): Unit = {
    val processes = new OpenEOProcesses()
    def mockCube(minTime: ZonedDateTime, maxTime: ZonedDateTime, bands: Seq[String], cellType: CellType = ShortConstantNoDataCellType): MultibandTileLayerRDD[SpaceTimeKey] = {
      val layout = LayoutDefinition(Extent(0, 0, 25600, 25600), TileLayout(20, 20, 128, 128))
      val bounds = KeyBounds(SpaceTimeKey(0, 0, minTime), SpaceTimeKey(19, 19, maxTime))
      val metadata = TileLayerMetadata(cellType, layout, layout.extent, CRS.fromEpsgCode(32631), bounds)
      val rdd = ContextRDD(OpenEOProcessesSpec.sc.emptyRDD[(SpaceTimeKey, MultibandTile)], metadata)
      val wrapped = processes.wrapCube(rdd)
      wrapped.openEOMetadata.setBandNames(bands.asJava)
      wrapped
    }

    // 15-day 3-band 128x128 int16 (Belgium benchmark): ~0.094 MB/tile * 15 = ~1.41 MB/spatialKey -> 64/1.41 = 45 -> reduction 5 (32 tiles/partition)
    val belgiumCube = mockCube(ZonedDateTime.parse("2024-06-20T00:00:00Z"), ZonedDateTime.parse("2024-07-04T00:00:00Z"), Seq("B04", "B03", "B02"))
    assertEquals(5, processes.computeByTileIndexReduction(belgiumCube))

    // 1-year 10-band 128x128 int16: ~0.31 MB/tile * 366 = ~114 MB/spatialKey -> falls back safely to reduction 0
    val yearCube = mockCube(ZonedDateTime.parse("2024-01-01T00:00:00Z"), ZonedDateTime.parse("2024-12-31T00:00:00Z"), (1 to 10).map(i => s"B$i"))
    assertEquals(0, processes.computeByTileIndexReduction(yearCube))

    // Sub-daily 15-day 3-band cube (non-midnight timestamps): conservative 24x factor keeps reduction at 0
    val hourlyCube = mockCube(ZonedDateTime.parse("2024-06-20T06:00:00Z"), ZonedDateTime.parse("2024-07-04T18:00:00Z"), Seq("B04", "B03", "B02"))
    assertEquals(0, processes.computeByTileIndexReduction(hourlyCube))
  }

  @Test
  def testTransformTimeDimensionReducesTasksForDenseCube(): Unit = {
    val dates = Seq("2024-06-20T00:00:00Z", "2024-06-25T00:00:00Z", "2024-07-04T00:00:00Z").map(ZonedDateTime.parse)
    val tileSize = 128
    val grid = 8 // 8x8 = 64 spatial tiles
    val layout = LayoutDefinition(Extent(0, 0, grid * tileSize * 10.0, grid * tileSize * 10.0), TileLayout(grid, grid, tileSize, tileSize))
    val bounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(grid - 1, grid - 1, dates.last))
    val metadata = TileLayerMetadata(ShortConstantNoDataCellType, layout, layout.extent, CRS.fromEpsgCode(32631), bounds)
    val partitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly, implicitly, new ConfigurableSpaceTimePartitioner(11))

    val entries = for {
      col <- 0 until grid
      row <- 0 until grid
      (date, idx) <- dates.zipWithIndex
    } yield {
      val v = (col * 100 + row * 10 + idx + 1).toShort
      val band = ShortArrayTile.fill(v, tileSize, tileSize)
      (SpaceTimeKey(col, row, date), MultibandTile(band, band, band))
    }

    val processes = new OpenEOProcesses()
    val rdd = ContextRDD(OpenEOProcessesSpec.sc.parallelize(entries).partitionBy(partitioner), metadata)
    val cube = processes.wrapCube(rdd)
    cube.openEOMetadata.setBandNames(util.Arrays.asList("B04", "B03", "B02"))

    val reduced = processes.reduceTimeDimension(
      cube,
      TestOpenEOProcessScriptBuilder.createMax(ShortConstantNoDataCellType),
      util.Collections.emptyMap()
    )

    // With indexReduction=5 (32 spatial tiles/partition), 64 spatial tiles fit in 2 partitions instead of 64
    assertTrue(reduced.getNumPartitions <= 4,
      s"Expected reduced partition count <= 4 for 64 spatial tiles, got ${reduced.getNumPartitions}")

    val results = reduced.collect().toMap
    assertEquals(grid * grid, results.size)
    for (col <- 0 until grid; row <- 0 until grid) {
      val expectedMax = col * 100 + row * 10 + 3
      assertEquals(expectedMax, results(SpatialKey(col, row)).band(0).get(0, 0))
    }
  }

  @Test
  def testCreatePartitionerSpatialOnlySkipsShuffleInReduceTimeDimension(): Unit = {
    def countShuffleDependenciesUntil(rdd: RDD[_], stopAt: RDD[_]): Int = {
      if (rdd eq stopAt) 0
      else rdd.dependencies.map {
        case dep: ShuffleDependency[_, _, _] => 1 + countShuffleDependenciesUntil(dep.rdd, stopAt)
        case dep => countShuffleDependenciesUntil(dep.rdd, stopAt)
      }.sum
    }

    val dates = Seq("2024-06-20T00:00:00Z", "2024-06-25T00:00:00Z", "2024-07-04T00:00:00Z").map(ZonedDateTime.parse)
    val tileSize = 128
    val grid = 8
    val layout = LayoutDefinition(Extent(0, 0, grid * tileSize * 10.0, grid * tileSize * 10.0), TileLayout(grid, grid, tileSize, tileSize))
    val bounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(grid - 1, grid - 1, dates.last))
    val metadata = TileLayerMetadata(ShortConstantNoDataCellType, layout, layout.extent, CRS.fromEpsgCode(32631), bounds)

    val params = new DataCubeParameters()
    params.setPartitionerTemporalResolution("None")

    val entries = for {
      col <- 0 until grid
      row <- 0 until grid
      (date, idx) <- dates.zipWithIndex
    } yield {
      val v = (col * 100 + row * 10 + idx + 1).toShort
      val band = ShortArrayTile.fill(v, tileSize, tileSize)
      (SpaceTimeKey(col, row, date), MultibandTile(band, band, band))
    }
    val baseRdd = OpenEOProcessesSpec.sc.parallelize(entries)

    // 1. Dense cube -> ByTileSpacetimePartitioner with temporal-depth-aware indexReduction, zero extra shuffle in reduceTimeDimension
    val densePartitioner = DatacubeSupport.createPartitioner(Some(params), baseRdd.keys, metadata, bandCount = 3).get
    densePartitioner.index match {
      case byTile: ByTileSpacetimePartitioner => assertEquals(5, byTile.indexReduction)
      case other => fail(s"Expected ByTileSpacetimePartitioner for dense spatial-only cube, got $other")
    }

    val processes = new OpenEOProcesses()
    val partitionedRdd = baseRdd.partitionBy(densePartitioner)
    val cube = processes.wrapCube(ContextRDD(partitionedRdd, metadata))
    cube.openEOMetadata.setBandNames(util.Arrays.asList("B04", "B03", "B02"))

    val reduced = processes.reduceTimeDimension(
      cube,
      TestOpenEOProcessScriptBuilder.createMax(ShortConstantNoDataCellType),
      util.Collections.emptyMap()
    )
    assertEquals(0, countShuffleDependenciesUntil(reduced, partitionedRdd),
      "reduceTimeDimension should not shuffle when input already uses ByTileSpacetimePartitioner")

    val results = reduced.collect().toMap
    assertEquals(grid * grid, results.size)
    for (col <- 0 until grid; row <- 0 until grid) {
      assertEquals(col * 100 + row * 10 + 3, results(SpatialKey(col, row)).band(0).get(0, 0))
    }

    // 2. Sparse cube (cluster of 4x4 spatial keys across 50 dates inside a 20x20 grid) -> SparseSpaceOnlyPartitioner bounded by temporal depth
    val sparseStart = ZonedDateTime.parse("2024-01-01T00:00:00Z")
    val sparseDates = (0 until 50).map(i => sparseStart.plusDays(i.toLong))
    val sparseLayout = LayoutDefinition(Extent(0, 0, 20 * 256 * 10.0, 20 * 256 * 10.0), TileLayout(20, 20, 256, 256))
    val sparseBounds = KeyBounds(SpaceTimeKey(0, 0, sparseDates.head), SpaceTimeKey(19, 19, sparseDates.last))
    val sparseMetadata = TileLayerMetadata(ShortConstantNoDataCellType, sparseLayout, sparseLayout.extent, CRS.fromEpsgCode(32631), sparseBounds)
    val sparseKeys = for {
      col <- 0 until 4
      row <- 0 until 4
      date <- sparseDates
    } yield SpaceTimeKey(col, row, date)

    val sparsePartitioner = DatacubeSupport.createPartitioner(Some(params), OpenEOProcessesSpec.sc.parallelize(sparseKeys), sparseMetadata, bandCount = 4).get
    sparsePartitioner.index match {
      case sparse: SparseSpaceOnlyPartitioner =>
        assertEquals(1, sparse.indexReduction)
      case other =>
        fail(s"Expected SparseSpaceOnlyPartitioner for sparse spatial-only cube, got $other")
    }

    // 3. Small spatial bounds (maxKeys <= 4) with temporalResolution="None" -> ByTileSpacetimePartitioner
    val smallBounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(1, 1, dates.last))
    val smallMetadata = metadata.copy(bounds = smallBounds)
    val smallPartitioner = DatacubeSupport.createPartitioner(Some(params), OpenEOProcessesSpec.sc.emptyRDD[SpaceTimeKey], smallMetadata, bandCount = 3).get
    smallPartitioner.index match {
      case _: ByTileSpacetimePartitioner =>
      case other => fail(s"Expected ByTileSpacetimePartitioner for small spatial-only cube, got $other")
    }

    // 4. Explicit partitionerIndexReduction override is honored
    val explicitParams = new DataCubeParameters()
    explicitParams.setPartitionerTemporalResolution("None")
    explicitParams.setPartitionerIndexReduction(2)
    DatacubeSupport.createPartitioner(Some(explicitParams), baseRdd.keys, metadata, bandCount = 3).get.index match {
      case byTile: ByTileSpacetimePartitioner => assertEquals(2, byTile.indexReduction)
      case other => fail(s"Expected ByTileSpacetimePartitioner, got $other")
    }
    DatacubeSupport.createPartitioner(Some(explicitParams), OpenEOProcessesSpec.sc.parallelize(sparseKeys), sparseMetadata, bandCount = 4).get.index match {
      case sparse: SparseSpaceOnlyPartitioner => assertEquals(2, sparse.indexReduction)
      case other => fail(s"Expected SparseSpaceOnlyPartitioner, got $other")
    }
  }

}
