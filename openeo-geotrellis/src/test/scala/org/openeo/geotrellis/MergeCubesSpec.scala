package org.openeo.geotrellis

import geotrellis.layer.{SpaceTimeKey, _}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.spark._
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.util.withGetComponentMethods
import geotrellis.vector.Extent
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted, SparkListenerStageSubmitted, SparkListenerTaskEnd}
import org.apache.spark.{NarrowDependency, OneToOneDependency, ShuffleDependency, SparkConf, SparkContext, SparkTestHelper}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource}
import org.openeo.geotrellis.GeneralUtils.safeConvert
import org.openeo.geotrellis.LayerFixtures._
import org.openeo.geotrellis.geotiff.saveRDD
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, ByTileSpatialPartitioner, ConfigurableSpaceTimePartitioner, OpenEORasterCube, OpenEORasterCubeMetadata, SparseSpaceTimePartitioner, SparseSpatialPartitioner, SpatialKeysProvider}

import java.nio.file.{Files, Paths}
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.reflect.io.Directory

object MergeCubesSpec {

  var sc: SparkContext = _

  @BeforeAll
  def setupSpark(): Unit = {
    sc = {
      val conf = new SparkConf().setMaster("local[2,2]").setAppName(getClass.getSimpleName)
        .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .set("spark.kryo.registrator", classOf[geotrellis.spark.store.kryo.KryoRegistrator].getName)
      SparkContext.getOrCreate(conf)
    }
  }

  @AfterAll
  def tearDownSpark(): Unit = sc.stop()

  private def getDebugTile: MutableArrayTile = {
    val size = 256
    val arr = ListBuffer[Byte]()
    for {
      row <- 1 to size
      col <- 1 to size
    } {
      // Make a small shape to make it easier to debug:
      arr += {
        if (row < size / 2) 100.toByte else (if (col < size / 3) 200.toByte else 0.toByte)
      }
    }

    val tile = ByteConstantNoDataArrayTile.apply(arr.toArray, size, size)
    tile.set(0, 0, 1)
    tile.set(0, 1, tile.cellType.noDataValue)
    tile
  }

  def simpleMeanSquaredError(tileA: Tile, tileB: Tile): Double = {
    val diff = safeConvert(tileA, DoubleConstantNoDataCellType).localSubtract(safeConvert(tileB,DoubleConstantNoDataCellType))
    // The geotrellis .map() fills the tile with '0' values instead of 'noDataValue', so avoid.
    val diffArr = diff.toArrayDouble().filter(!isNoData(_))
    val squared = diffArr.map(v => v * v)
    squared.sum / squared.length
  }

  object AggregationType extends Enumeration {
    case class Val(fileMarker: String) extends super.Val

    implicit def valueToVal(x: Value): Val = x.asInstanceOf[Val]

    val no: Val = Val("noAggregate")
    val simple: Val = Val("simpleAggregate")
    val extraNoData: Val = Val("extraNoDataAggregate")
  }

  def testMergeCubesTiledNoDataArguments: java.util.stream.Stream[Arguments] = util.Arrays.stream((
    for {
      r <- Seq(AggregationType.no, AggregationType.simple, AggregationType.extraNoData)
      g <- Seq(AggregationType.no, AggregationType.simple, AggregationType.extraNoData)
      b <- Seq(AggregationType.no) // No need to run all combinations to test all what is needed
    } yield Arguments.of(r, g, b)
    ).toArray)

  /**
   * Partitioner index variants that mergeCubes_SpaceTime_Spatial (and its underlying
   * leftJoinSpacetimeSpatial join implementation) needs to support on the left (SpaceTimeKey) side.
   */
  def mergeCubesSpaceTimeSpatialPartitionerVariants: java.util.stream.Stream[Arguments] = util.Arrays.stream(Array(
    Arguments.of("configurable"),
    Arguments.of("byTile"),
    Arguments.of("sparseWithKeys"),
    Arguments.of("sparseNoKeys"),
  ))
}

class MergeCubesSpec {

  import MergeCubesSpec._

  @Test def testMergeCubesCrsResample(): Unit = {
    val path = "/tmp/testMergeCubesCrsResample/"
    new Directory(Paths.get(path).toFile).deleteRecursively()
    Files.createDirectories(Paths.get(path))
    val specialTile = MergeCubesSpec.getDebugTile
    // Avoid global extent to avoid errors when reprojecting
    val extentEpsg32631 = defaultExtentEpsg32631
    val otherCrs = CRS.fromEpsgCode(32631)
    val extentLatLng = extentEpsg32631.reproject(otherCrs, LatLng)
    val tileLayerRDD = tileToSpaceTimeDataCube(specialTile, Some(extentLatLng))
    saveRDD(tileLayerRDD.toSpatial(tileLayerRDD.keys.collect().head.time), 1, path + "tileLayerRDD.tiff")
    val extend = tileLayerRDD.metadata.layout.extent
    val ld = LayoutDefinition(RasterExtent(extentEpsg32631, CellSize(extentEpsg32631.width / specialTile.cols, extentEpsg32631.height / specialTile.rows)), specialTile.cols, specialTile.rows)
    val tileLayerRDD_tiled = tileLayerRDD.reproject(otherCrs, ld)._2
    saveRDD(tileLayerRDD_tiled.toSpatial(tileLayerRDD_tiled.keys.collect().head.time), 1, path + "tileLayerRDD_tiled.tiff")

    val wrappedRDD = new OpenEORasterCube[SpaceTimeKey](tileLayerRDD.rdd, tileLayerRDD.metadata, new OpenEORasterCubeMetadata(Seq("B01", "B02")))
    val merged = new OpenEOProcesses().mergeCubes(wrappedRDD, tileLayerRDD_tiled, null)
    saveRDD(wrappedRDD.toSpatial(wrappedRDD.keys.collect().head.time), 1, path + "wrappedRDD.tiff")
    saveRDD(merged.toSpatial(merged.keys.collect().head.time), 1, path + "merged.tiff")

    val firstTile: MultibandTile = merged.toJavaRDD.take(1).get(0)._2
    assertEquals(4, firstTile.bandCount)
    assertEquals(specialTile, firstTile.band(0))

    // Due to resampling with interpolation, some artifacts may occur. So use fuzzy compare with MSE:
    val mse = MergeCubesSpec.simpleMeanSquaredError(specialTile, firstTile.band(2))
    println("MSE = " + mse)
    assertTrue(mse < 0.1)
  }

  @Test def testMergeCubesTiledResample(): Unit = {
    val path = "/tmp/testMergeCubesTiledResample/"
    Files.createDirectories(Paths.get(path))
    val specialTile = MergeCubesSpec.getDebugTile
    // Avoid global extent to avoid errors when reprojecting
    val tileLayerRDD = tileToSpaceTimeDataCube(specialTile, Some(LayerFixtures.defaultExtent))
    val tileLayerRDD_tiled = tileToSpaceTimeDataCube(specialTile, Some(LayerFixtures.defaultExtent), 2)

    val wrappedRDD = new OpenEORasterCube[SpaceTimeKey](tileLayerRDD.rdd, tileLayerRDD.metadata, new OpenEORasterCubeMetadata(Seq("B01", "B02")))
    val merged = new OpenEOProcesses().mergeCubes(wrappedRDD, tileLayerRDD_tiled, null)
    saveRDD(wrappedRDD.toSpatial(wrappedRDD.keys.collect().head.time), 1, path + "wrappedRDD.tiff")
    saveRDD(merged.toSpatial(merged.keys.collect().head.time), 1, path + "merged.tiff")

    val firstTile: MultibandTile = merged.toJavaRDD.take(1).get(0)._2
    assertEquals(4, firstTile.bandCount)
    assertEquals(specialTile, firstTile.band(0))

    // Due to resampling with interpolation, some artifacts may occur. So use fuzzy compare with MSE:
    val mse = MergeCubesSpec.simpleMeanSquaredError(specialTile, firstTile.band(2))
    println("MSE = " + mse)
    assertTrue(mse < 0.1)
  }


  /**
   * Combining aggregate_temporal and merge_cubes can leave the tiles RDD in a bad state.
   * This only causes problems when an other merge_cubes is called.
   * To trigger 2 different errors, and to make sure no errors remain, we iterate all possible combinations of those.
   * 3 layers, called R, G and B are merged. They exists out of some tiles that will make 8 different ways of overlapping.
   * Plus, this test is parameterized to get all combinations of aggregate_temporal
   */
  @ParameterizedTest
  @MethodSource(Array("testMergeCubesTiledNoDataArguments"))
  def testMergeCubesTiledNoData(aggregateR: AggregationType.Value,
                                aggregateG: AggregationType.Value,
                                aggregateB: AggregationType.Value,
                               ): Unit = {
    val path = "tmp/testMergeCubesTiledNoData/" + aggregateR + aggregateG + aggregateB + "/"
    Files.createDirectories(Paths.get(path))
    val p = new OpenEOProcesses()

    def aggregate(rdd: MultibandTileLayerRDD[SpaceTimeKey],
            aggregationType: AggregationType.Value,
           ): MultibandTileLayerRDD[SpaceTimeKey] = {
      val startDate = rdd.keys.collect().head.time
      if (aggregationType == AggregationType.no) {
        rdd
      } else {
        val intervals = if (aggregationType == AggregationType.extraNoData) {
          List(startDate, startDate, startDate.plusMonths(1), startDate.plusMonths(1)).map(DateTimeFormatter.ISO_INSTANT.format(_)).asJava
        } else {
          List(startDate, startDate).map(DateTimeFormatter.ISO_INSTANT.format(_)).asJava
        }

        val labels = if (aggregationType == AggregationType.extraNoData) {
          List(startDate, startDate.plusMonths(1)).map(DateTimeFormatter.ISO_INSTANT.format(_)).asJava
        } else {
          List(startDate).map(DateTimeFormatter.ISO_INSTANT.format(_)).asJava
        }

        val composite = p.aggregateTemporal(
          rdd,
          intervals,
          labels,
          TestOpenEOProcessScriptBuilder.createMedian(true, rdd.metadata.cellType),
          java.util.Collections.emptyMap()
        )
        val tmp2 = new ContextRDD(composite, composite.metadata)
        tmp2
      }
    }

    val tileLayerRDD_R = aggregate(buildSpatioTemporalDataCubePattern(), aggregateR)
    val tileLayerRDD_G = aggregate(buildSpatioTemporalDataCubePattern(patternScale = 2), aggregateG)
    val tileLayerRDD_B = aggregate(buildSpatioTemporalDataCubePattern(patternScale = 4), aggregateB)

    assertEquals(DoubleConstantNoDataCellType,tileLayerRDD_R.metadata.cellType)

    val tileLayerRDD_RG = new OpenEOProcesses().mergeCubes(tileLayerRDD_R, tileLayerRDD_G, null)
    val tileLayerRDD_RGB = new OpenEOProcesses().mergeCubes(tileLayerRDD_RG, tileLayerRDD_B, null)
    saveRDD(tileLayerRDD_R.toSpatial(tileLayerRDD_R.keys.collect().head.time), -1, path + "tileLayerRDD_R.tiff")
    saveRDD(tileLayerRDD_G.toSpatial(tileLayerRDD_G.keys.collect().head.time), -1, path + "tileLayerRDD_G.tiff")
    saveRDD(tileLayerRDD_B.toSpatial(tileLayerRDD_B.keys.collect().head.time), -1, path + "tileLayerRDD_B.tiff")
    saveRDD(tileLayerRDD_RG.toSpatial(tileLayerRDD_RG.keys.collect().head.time), -1, path + "tileLayerRDD_RG.tiff")
    saveRDD(tileLayerRDD_RGB.toSpatial(tileLayerRDD_RGB.keys.collect().head.time), -1, path + "tileLayerRDD_RGB.tiff")
    // No error should pop up when saving the images.
  }

  @Test def testSimpleMeanSquaredError(): Unit = {
    val size = 8
    val arr = ListBuffer[Byte]()
    for {
      row <- 1 to size
      col <- 1 to size
    } {
      arr += {
        if (row < size / 2 && col < size / 2) ByteConstantNoDataCellType.noDataValue else 100.toByte
      }
    }
    val specialTile: MutableArrayTile = ByteArrayTile.apply(arr.toArray, size, size)
    specialTile.set(0, 0, 99)

    val plainTile: MutableArrayTile = ByteArrayTile.fill(100.toByte, size, size)
    val mse = MergeCubesSpec.simpleMeanSquaredError(specialTile, plainTile)
    println("MSE = " + mse)
    assertTrue(mse < 0.1)
    assertTrue(mse > 0) // MSE could be 0, but here we expect something changed.
  }

  @Test def testMergeCubesBasic(): Unit = {
    val celltype: DataType = CellType.fromName("int8raw").withDefaultNoData
    val zeroTile: MutableArrayTile = ByteArrayTile.fill(0.toByte, 256, 256)
    zeroTile.set(0, 0, 1)
    zeroTile.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(zeroTile)
    val wrappedRDD = new OpenEORasterCube[SpaceTimeKey](tileLayerRDD.rdd,tileLayerRDD.metadata,new OpenEORasterCubeMetadata(Seq("B01","B02")))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(wrappedRDD, tileLayerRDD, null)
    val firstTile: MultibandTile = merged.toJavaRDD.take(1).get(0)._2
    System.out.println("firstTile = " + firstTile)
    assertEquals(4, firstTile.bandCount)
    assertEquals(zeroTile, firstTile.band(0))
    assertEquals(zeroTile, firstTile.band(2))
  }

  @Test def testMergeCubesSumOperator(): Unit = {
    val celltype: DataType = CellType.fromName("int8raw").withDefaultNoData
    val zeroTile: MutableArrayTile = ByteArrayTile.fill(0.toByte, 256, 256)
    zeroTile.set(0, 0, 1)
    zeroTile.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(zeroTile)
    val mergedOr: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(tileLayerRDD, tileLayerRDD, "sum")
    val firstTileSum: MultibandTile = mergedOr.toJavaRDD.take(1).get(0)._2
    System.out.println("firstTileOr = " + firstTileSum)
    assertEquals(2, firstTileSum.bandCount)
    assertEquals(2, firstTileSum.band(0).get(0, 0))
    assertTrue(firstTileSum.band(1).isNoDataTile)
  }

  @Test def testMergeCubeConcat(): Unit = { // Set up
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ArrayTile = ByteArrayTile.fill(5.toByte, 256, 256).convert(CellType.fromName("uint16"))
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band3, band3), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    // Do merge
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, null)
    // Check result
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(5, item._2.bandCount)
      assertEquals(2, item._2.band(0).get(0, 0))
      assertEquals(3, item._2.band(1).get(0, 0))
      assertEquals(5, item._2.band(2).get(0, 0))
      assertEquals(5, item._2.band(3).get(0, 0))
      assertEquals(5, item._2.band(4).get(0, 0))
    }
    assertEquals(CellType.fromName("int32ud-128"), merged.metadata.cellType)
  }


  @Test def testMergeCubeTemporalDisjointNoOp(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z", "2020-03-03T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-11-11T00:00:00Z", "2020-12-12T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, null)
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(5, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(4, item._2.bandCount)
      if (item._1.temporalKey.time.isBefore(ZonedDateTime.parse("2020-10-01T00:00:00Z"))) { // time range with left part bands
        assertEquals(2, item._2.band(0).get(0, 0))
        assertEquals(3, item._2.band(1).get(0, 0))
        assertTrue(item._2.band(2).isNoDataTile)
        assertTrue(item._2.band(3).isNoDataTile)
      }
      else { // time range with right part bands
        assertTrue(item._2.band(0).isNoDataTile)
        assertTrue(item._2.band(1).isNoDataTile)
        assertEquals(5, item._2.band(2).get(0, 0))
        assertEquals(8, item._2.band(3).get(0, 0))
      }
    }
  }

  @Test def testMergeCubePartialOverlapDifference(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-02-02T00:00:00Z", "2020-03-03T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "subtract")
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(3, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      val month: Int = item._1.temporalKey.time.getMonthValue
      if (month == 1) {
        assertEquals(2, item._2.band(0).get(0, 0))
        assertEquals(3, item._2.band(1).get(0, 0))
      }
      else {
        if (month == 2) {
          assertEquals(-(3), item._2.band(0).get(0, 0))
          assertEquals(-(5), item._2.band(1).get(0, 0))
        }
        else {
          assertEquals(5, item._2.band(0).get(0, 0))
          assertEquals(8, item._2.band(1).get(0, 0))
        }
      }
    }
  }

  @Test def testMergeCubeDifference_SpatialSpatial(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(MergeCubesSpec.sc,MultibandTile(band1,band2),TileLayout(4,4,256,256))
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(MergeCubesSpec.sc,MultibandTile(band3,band4),cube1.metadata.tileLayout)
    val processes = new OpenEOProcesses()
    val merged: MultibandTileLayerRDD[SpatialKey] = processes.mergeSpatialCubes(cube1, cube2, "subtract")

    for (item: (SpatialKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(-3, item._2.band(0).get(0, 0))
      assertEquals(-5, item._2.band(1).get(0, 0))
    }
  }

  @Test def testMergeCubeDifferenceCRS_SpatialSpatial(): Unit = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))

    val tileLayout = TileLayout(2,2,16,16)
    val tile1 = MultibandTile(band1,band2)
    val tile2 = MultibandTile(band3,band4)

    val crs = CRS.fromEpsgCode(32631)
    val extent = Extent(500000.00, 5650000.00, 507000.00, 5660950.00)
    val extentLatLng = extent.reproject(crs,LatLng)

    val cube1: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile1, extentLatLng), tileLayout, LatLng)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile2, extent), tileLayout, crs)
    val processes = new OpenEOProcesses()
    val merged: MultibandTileLayerRDD[SpatialKey] = processes.mergeSpatialCubes(cube1, cube2, "mean")

    val difference = extent.compare(merged.metadata.layoutExtent)
    assertEquals(merged.metadata.extent, extentLatLng)
    assertEquals(merged.metadata.crs, LatLng)

    for (item: (SpatialKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(7, item._2.band(0).get(0, 0))
      assertEquals(3, item._2.band(1).get(0, 0))
    }
  }

  @Test def testMergeCubeDifferenceExtent_SpatialSpatial(): Unit = {
    val tilesSize = 16
    val band1 = ByteArrayTile.fill(5.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte))

    val band3 = ByteArrayTile.fill(9.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte))

    val tileLayout1 = TileLayout(2,2,tilesSize/2,tilesSize/2)
    val tileLayout2 = TileLayout(1,1,tilesSize,tilesSize)
    val tile1 = MultibandTile(band1,band2)
    val tile2 = MultibandTile(band3,band4)

    val extent1 = Extent(3.0, 51.0, 4.0, 52.0)
    val extent2 = Extent(3.5, 51.5, 4.5, 52.5)

    val cube1: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile1, extent1), tileLayout1, LatLng)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile2, extent2), tileLayout2, LatLng)

    val processes = new OpenEOProcesses()
    val merged: MultibandTileLayerRDD[SpatialKey] = processes.mergeSpatialCubes(cube1, cube2, "mean")

    assertEquals(LayoutDefinition(extent1.combine(extent2),TileLayout(3,3,tilesSize/2,tilesSize/2)), merged.metadata.layout)

    for (item: (SpatialKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      item match {
        case (SpatialKey(0,0), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case (SpatialKey(0,1), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(0,2), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(1,0), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(1,1), tile) =>
          assertEquals(7, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(1,2), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(2,0), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(2,1), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpatialKey(2,2), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case _ => fail("Unexpected spatial key")
      }
    }
  }


  @Test def testMergeCubeDifference_SpatialSpaceTime(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(MergeCubesSpec.sc,MultibandTile(band3,band4),cube1.metadata.tileLayout)
    val processes = new OpenEOProcesses()
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = processes.mergeCubes_SpaceTime_Spatial(ContextRDD(processes.applySpacePartitioner(cube1,cube1.metadata.bounds.get),cube1.metadata), cube2, "subtract",true)
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      val month: Int = item._1.temporalKey.time.getMonthValue
      if (month == 1) {
        assertEquals(3, item._2.band(0).get(0, 0))
        assertEquals(5, item._2.band(1).get(0, 0))
      }
      else {
        if (month == 2) {
          assertEquals(3, item._2.band(0).get(0, 0))
          assertEquals(5, item._2.band(1).get(0, 0))
        }
      }
    }
  }

  private def mergeSpaceTimeSpatialWithDifferentResolution(swapOperands: Boolean) = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    // coarser resolution and smaller tiles than the spacetime cube
    val band3 = ByteArrayTile.fill(9.toByte, 16, 16).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 16, 16).withNoData(Some(0.toByte))

    val extent1 = Extent(3.00, 51.00, 3.10, 51.10)
    val extent2 = Extent(3.05, 51.05, 3.15, 51.15)

    val cube1 = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extent1), tilingFactor = 2)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(MultibandTile(band3, band4), extent2), TileLayout(2, 2, 8, 8), LatLng)
    val processes = new OpenEOProcesses()
    val merged = processes.mergeCubes_SpaceTime_Spatial(ContextRDD(processes.applySpacePartitioner(cube1, cube1.metadata.bounds.get), cube1.metadata), cube2, null, swapOperands = swapOperands)
    (cube1, cube2, merged)
  }

  private def assertCellSizeEquals(expected: CellSize, actual: CellSize): Unit = {
    assertEquals(expected.width, actual.width, 1e-9)
    assertEquals(expected.height, actual.height, 1e-9)
  }

  private def assertMetadataCoversBothCubes(merged: MultibandTileLayerRDD[SpaceTimeKey], extents: Extent*): Unit = {
    val md = merged.metadata
    extents.foreach(e => assertTrue(md.extent.contains(e), s"merged extent ${md.extent} should contain $e"))
    extents.foreach(e => assertTrue(md.layout.extent.contains(e), s"merged layout extent ${md.layout.extent} should contain $e"))
    val kb = md.bounds.get
    assertTrue(kb.minKey.col >= 0 && kb.minKey.row >= 0)
    assertTrue(kb.maxKey.col < md.layout.layoutCols && kb.maxKey.row < md.layout.layoutRows)
    // spatial bounds cover the union of both cubes
    val expectedSpatial = md.layout.mapTransform.extentToBounds(extents.reduce(_ combine _).buffer(-md.cellwidth / 4))
    assertEquals(expectedSpatial.colMin, kb.minKey.col)
    assertEquals(expectedSpatial.rowMin, kb.minKey.row)
    assertEquals(expectedSpatial.colMax, kb.maxKey.col)
    assertEquals(expectedSpatial.rowMax, kb.maxKey.row)
    // all keys of the data are within the bounds
    merged.keys.collect().foreach(k => assertTrue(kb.includes(k), s"key $k not in bounds $kb"))
  }

  @Test def testMergeSpaceTimeSpatialMetadataIsUnion_spacetimeDominant(): Unit = {
    val (cube1, cube2, merged) = mergeSpaceTimeSpatialWithDifferentResolution(swapOperands = false)
    assertEquals(cube1.metadata.crs, merged.metadata.crs)
    assertCellSizeEquals(cube1.metadata.cellSize, merged.metadata.cellSize)
    assertEquals(cube1.metadata.tileCols, merged.metadata.tileCols)
    assertEquals(cube1.metadata.bounds.get.minKey.instant, merged.metadata.bounds.get.minKey.instant)
    assertEquals(cube1.metadata.bounds.get.maxKey.instant, merged.metadata.bounds.get.maxKey.instant)
    assertMetadataCoversBothCubes(merged, cube1.metadata.extent, cube2.metadata.extent)
    assertEquals(4, merged.first()._2.bandCount)
  }

  @Test def testMergeSpaceTimeSpatialMetadataIsUnion_spatialDominant(): Unit = {
    val (cube1, cube2, merged) = mergeSpaceTimeSpatialWithDifferentResolution(swapOperands = true)
    // the spatial cube was the left operand: it determines the grid
    assertEquals(cube2.metadata.crs, merged.metadata.crs)
    assertCellSizeEquals(cube2.metadata.cellSize, merged.metadata.cellSize)
    assertEquals(cube2.metadata.tileCols, merged.metadata.tileCols)
    // the temporal dimension still comes from the spacetime cube
    assertEquals(cube1.metadata.bounds.get.minKey.instant, merged.metadata.bounds.get.minKey.instant)
    assertEquals(cube1.metadata.bounds.get.maxKey.instant, merged.metadata.bounds.get.maxKey.instant)
    assertMetadataCoversBothCubes(merged, cube1.metadata.extent, cube2.metadata.extent)
    val tiles = merged.collect()
    assertEquals(2, tiles.map(_._1.temporalKey).distinct.length)
    tiles.foreach { case (_, tile) =>
      assertEquals(4, tile.bandCount)
      assertEquals(cube2.metadata.tileCols, tile.cols)
    }
  }

  @Test def testMergeCubeDifferenceExtent_SpatialSpaceTime(): Unit = {

    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))

    val tileLayout1 = TileLayout(2,2,16,16)
    val tileLayout2 = TileLayout(1,1,32,32)
    val tile1 = MultibandTile(band1,band2)
    val tile2 = MultibandTile(band3,band4)

    val extent1 = Extent(3.00, 51.00, 3.10, 51.10)
    val extent2 = Extent(3.05, 51.05, 3.15, 51.15)

    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extent1), tilingFactor = 2)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile2, extent2), tileLayout2, LatLng)
    val processes = new OpenEOProcesses()
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = processes.mergeCubes_SpaceTime_Spatial(ContextRDD(processes.applySpacePartitioner(cube1,cube1.metadata.bounds.get),cube1.metadata), cube2, "mean",swapOperands = false)
    val mergedTimes: Array[TemporalKey] = merged.map((p: (SpaceTimeKey, MultibandTile)) => p._1.temporalKey).collect.distinct
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      item match {
        case (SpaceTimeKey(0,0,t), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case (SpaceTimeKey(0,1,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(0,2,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,0,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,1,t), tile) =>
          assertEquals(7, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,2,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,0,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,1,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,2,t), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case _ => fail("Unexpected spatial key")
      }
    }
  }

  @Test
  def testMergeSpaceTimeSpatialKeepsRightOnlyTiles(): Unit = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(4.toByte, 32, 32).withNoData(Some(0.toByte))
    val extent1 = Extent(3.00, 51.00, 3.10, 51.10)
    val extent2 = Extent(3.05, 51.05, 3.15, 51.15)
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z")

    val cube1 = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), dates, Some(extent1), tilingFactor = 2)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(MultibandTile(band3, band4), extent2), TileLayout(1, 1, 32, 32), LatLng)
    val processes = new OpenEOProcesses()
    val leftCube = ContextRDD(processes.applySpacePartitioner(cube1, cube1.metadata.bounds.get), cube1.metadata)

    val rightOnlyKeys = Set(SpatialKey(1, 0), SpatialKey(2, 0), SpatialKey(2, 1))

    // band concatenation
    val merged = processes.mergeCubes_SpaceTime_Spatial(leftCube, cube2, null, swapOperands = false)
    val tiles = merged.collect()
    assertTrue(rightOnlyKeys.subsetOf(tiles.map(_._1.spatialKey).toSet))
    assertEquals(dates.size, tiles.map(_._1.temporalKey).distinct.length)
    assertTrue(merged.partitioner.isDefined)
    for ((key, tile) <- tiles if rightOnlyKeys.contains(key.spatialKey)) {
      assertEquals(4, tile.bandCount)
      assertTrue(isNoData(tile.band(0).get(0, 0)))
      assertTrue(isNoData(tile.band(1).get(0, 0)))
      assertEquals(9, tile.band(2).get(0, 0))
      assertEquals(4, tile.band(3).get(0, 0))
    }
    tiles.foreach { case (key, _) => assertTrue(merged.metadata.bounds.get.includes(key)) }

    // overlap resolver: right-only tiles keep the right values
    val resolved = processes.mergeCubes_SpaceTime_Spatial(leftCube, cube2, "mean", swapOperands = false).collect()
    assertEquals(rightOnlyKeys.size * dates.size, resolved.count { case (key, _) => rightOnlyKeys.contains(key.spatialKey) })
    for ((key, tile) <- resolved if rightOnlyKeys.contains(key.spatialKey)) {
      assertEquals(9, tile.band(0).get(0, 0))
      assertEquals(4, tile.band(1).get(0, 0))
    }
  }

  /**
   * The number of Spark jobs that are started while evaluating `body`.
   * Building a merged cube should be lazy: the keys of the input cubes must not be collected on the driver, because
   * every collect evaluates the whole lineage of the cube (https://github.com/Open-EO/openeo-geotrellis-extensions/issues/999).
   */
  private def sparkJobsStartedBy[T](body: => T): (T, Int) = {
    val jobCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = jobCount.incrementAndGet()
    }
    sc.addSparkListener(listener)
    try {
      val result = body
      // Listener events are delivered asynchronously.
      SparkTestHelper.waitUntilListenerBusEmpty(sc)
      (result, jobCount.get())
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  private def spaceTimeCubeWithKeysInPartitioner(cube: MultibandTileLayerRDD[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val keys = cube.keys.collect()
    val index = new SparseSpaceTimePartitioner(keys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted, 0, Some(keys))
    val partitioner = SpacePartitioner(cube.metadata.bounds)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), index)
    ContextRDD(cube.partitionBy(partitioner), cube.metadata)
  }

  private def spatialCubeWithKeysInPartitioner(cube: MultibandTileLayerRDD[SpatialKey]): MultibandTileLayerRDD[SpatialKey] = {
    val keys = cube.keys.collect()
    val index = new SparseSpatialPartitioner(keys.map(ByTileSpatialPartitioner.toIndex).distinct.sorted, 0, Some(keys))
    val partitioner = SpacePartitioner(cube.metadata.bounds)(SpatialKey.Boundable, ClassTag(classOf[SpatialKey]), index)
    ContextRDD(cube.partitionBy(partitioner), cube.metadata)
  }

  /**
   * A spacetime cube (2 timestamps) that only has the tiles in column 0 of a 2x2 layout, and a spatial cube with tiles
   * for the complete layout. The tiles in column 1 only exist in the spatial cube. Both cubes have the same layout, so
   * merging them does not involve resampling.
   */
  private case class RightOnlyTilesFixture(fullCube: MultibandTileLayerRDD[SpaceTimeKey], left: MultibandTileLayerRDD[SpaceTimeKey],
                                           right: MultibandTileLayerRDD[SpatialKey], dates: Seq[String]) {
    val rightOnlyKeys: Set[SpatialKey] = Set(SpatialKey(1, 0), SpatialKey(1, 1))
    val expectedKeys: Set[SpaceTimeKey] = fullCube.keys.collect().toSet
  }

  private def rightOnlyTilesFixture(): RightOnlyTilesFixture = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val rightTile = MultibandTile(ByteArrayTile.fill(9.toByte, 16, 16).withNoData(Some(0.toByte)), ByteArrayTile.fill(4.toByte, 16, 16).withNoData(Some(0.toByte)))
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z")

    val fullCube = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), dates, Some(Extent(3.00, 51.00, 3.10, 51.10)), tilingFactor = 2)
    val left = ContextRDD(fullCube.filter(_._1.col == 0), fullCube.metadata)
    val firstInstant = fullCube.keys.map(_.instant).min()
    val right = ContextRDD(
      fullCube.filter(_._1.instant == firstInstant).map { case (key, _) => (key.spatialKey, rightTile) },
      fullCube.metadata.copy(bounds = GeneralUtils.toSpatialBounds(fullCube.metadata.bounds)))
    RightOnlyTilesFixture(fullCube, left, right, dates)
  }

  /** Every key once, and the tiles that only exist in the right cube at every timestamp with the values of the right cube. */
  private def assertKeepsRightOnlyTiles(merged: MultibandTileLayerRDD[SpaceTimeKey], fixture: RightOnlyTilesFixture): Unit = {
    val tiles = merged.collect()
    assertEquals(fixture.expectedKeys, tiles.map(_._1).toSet)
    assertEquals(fixture.expectedKeys.size, tiles.length, "no duplicate keys")
    assertEquals(fixture.rightOnlyKeys.size * fixture.dates.size, tiles.count { case (key, _) => fixture.rightOnlyKeys.contains(key.spatialKey) })
    for ((key, tile) <- tiles if fixture.rightOnlyKeys.contains(key.spatialKey)) {
      assertEquals(9, tile.band(0).get(0, 0))
      assertEquals(4, tile.band(1).get(0, 0))
    }
  }

  private def isPersisted(rdd: RDD[_]): Boolean = rdd.getStorageLevel != org.apache.spark.storage.StorageLevel.NONE

  @Test
  def testMergeSpaceTimeSpatialRightOnlyTilesWithoutCollectingKeys(): Unit = {
    val fixture = rightOnlyTilesFixture()
    val processes = new OpenEOProcesses()
    assertTrue(OpenEOProcesses.findPartitionerKeys(fixture.left).isEmpty, "the keys of the left cube are not known from its partitioner")

    val (merged, jobs) = sparkJobsStartedBy(processes.mergeCubes_SpaceTime_Spatial(fixture.left, fixture.right, "mean", swapOperands = false))
    assertEquals(0, jobs, "keys should not be collected on the driver")
    assertTrue(isPersisted(fixture.left), "the left cube is used more than once")
    assertKeepsRightOnlyTiles(merged, fixture)
  }

  @Test
  def testMergeSpaceTimeSpatialRightOnlyTilesWithByTilePartitioner(): Unit = {
    val fixture = rightOnlyTilesFixture()
    val processes = new OpenEOProcesses()
    val keys = fixture.left.keys.collect().map(_.spatialKey).distinct
    val partitioner = SpacePartitioner[SpaceTimeKey](fixture.left.metadata.bounds)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), new ByTileSpacetimePartitioner(Some(keys)))
    val evaluatedPartitions = sc.longAccumulator("evaluated partitions of the left cube")
    val partitioned = fixture.left.partitionBy(partitioner).mapPartitions({ partition => evaluatedPartitions.add(1); partition }, preservesPartitioning = true)
    val left = ContextRDD(partitioned, fixture.left.metadata)
    assertTrue(OpenEOProcesses.findPartitionerKeys(left).isEmpty, "a ByTileSpacetimePartitioner has no spacetime keys")

    val merged = processes.mergeCubes_SpaceTime_Spatial(left, fixture.right, "mean", swapOperands = false)
    assertTrue(isPersisted(left), "the left cube is used more than once")
    assertKeepsRightOnlyTiles(merged, fixture)
    // the join collects the timestamps of the left cube: that must not cost an extra evaluation of the cube
    assertEquals(left.getNumPartitions.toLong, evaluatedPartitions.value, "every partition of the left cube should be evaluated once")
  }

  @Test
  def testMergeSpaceTimeSpatialEvaluatesLeftCubeOnce(): Unit = {
    val fixture = rightOnlyTilesFixture()
    val processes = new OpenEOProcesses()
    val evaluatedPartitions = sc.longAccumulator("evaluated partitions of the left cube")
    val left = ContextRDD(fixture.left.mapPartitions({ partition => evaluatedPartitions.add(1); partition }, preservesPartitioning = true), fixture.left.metadata)

    val merged = processes.mergeCubes_SpaceTime_Spatial(left, fixture.right, "mean", swapOperands = false)
    assertKeepsRightOnlyTiles(merged, fixture)
    assertEquals(left.getNumPartitions.toLong, evaluatedPartitions.value, "every partition of the left cube should be evaluated once")
  }

  @Test
  def testMergeSpaceTimeSpatialRightOnlyTilesWithKeysInPartitioners(): Unit = {
    val fixture = rightOnlyTilesFixture()
    val processes = new OpenEOProcesses()
    val left = spaceTimeCubeWithKeysInPartitioner(fixture.left)
    assertTrue(OpenEOProcesses.findPartitionerKeys(left).isDefined)

    for (right <- Seq(fixture.right, spatialCubeWithKeysInPartitioner(fixture.right))) {
      val (merged, jobs) = sparkJobsStartedBy(processes.mergeCubes_SpaceTime_Spatial(left, right, "mean", swapOperands = false))
      assertEquals(0, jobs, "keys should not be collected on the driver")
      assertFalse(isPersisted(left), "no need to persist if the keys are known")
      assertKeepsRightOnlyTiles(merged, fixture)
    }
  }

  @Test
  def testMergeSpaceTimeSpatialWithoutRightOnlyTiles(): Unit = {
    val fixture = rightOnlyTilesFixture()
    val cube = fixture.fullCube
    val processes = new OpenEOProcesses()
    // same extent and layout as the left cube: every tile of the right cube is also in the left cube
    val band = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val rightCube: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(MultibandTile(band, band), cube.metadata.extent), TileLayout(2, 2, 16, 16), LatLng)

    for (leftCube <- Seq(cube, spaceTimeCubeWithKeysInPartitioner(cube)); right <- Seq(rightCube, spatialCubeWithKeysInPartitioner(rightCube))) {
      val merged = processes.mergeCubes_SpaceTime_Spatial(leftCube, right, "mean", swapOperands = false)
      assertEquals(fixture.expectedKeys, merged.keys.collect().toSet)
      assertEquals(fixture.dates.size, merged.keys.map(_.temporalKey).distinct().count().toInt)
    }
  }

  @Test def testMergeSpatialCubesRemapsKeysOfSparsePartitioner(): Unit = {
    val tilesSize = 16
    val tile1 = MultibandTile(ByteArrayTile.fill(5.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte)))
    val tile2 = MultibandTile(ByteArrayTile.fill(9.toByte, tilesSize, tilesSize).withNoData(Some(0.toByte)))
    val extent1 = Extent(3.0, 51.0, 4.0, 52.0)
    val extent2 = Extent(3.5, 51.5, 4.5, 52.5)
    val cube1: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile1, extent1), TileLayout(2, 2, tilesSize / 2, tilesSize / 2), LatLng)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile2, extent2), TileLayout(1, 1, tilesSize, tilesSize), LatLng)
    val processes = new OpenEOProcesses()

    val expected = processes.mergeSpatialCubes(cube1, cube2, "mean").collect().toMap
    val merged = processes.mergeSpatialCubes(spatialCubeWithKeysInPartitioner(cube1), cube2, "mean")
    val tiles = merged.collect().toMap

    // the sparse partitioner of the left cube refers to the key numbering of the original layout: the tiles of the
    // left cube must not get lost because their new keys are not in it
    // the merged layout extends to the north-east of the left cube: the tiles of the left cube are in rows 1 and 2
    val leftKeys = Set(SpatialKey(0, 1), SpatialKey(1, 1), SpatialKey(0, 2), SpatialKey(1, 2))
    assertTrue(leftKeys.subsetOf(expected.keySet))
    assertTrue(leftKeys.subsetOf(tiles.keySet), s"missing tiles: ${leftKeys -- tiles.keySet}")
    leftKeys.foreach(key => assertEquals(expected(key), tiles(key), s"tile $key"))
  }

  @Test def testMergeCubeDifferenceCRS_SpatialSpaceTime(): Unit = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))

    val tileLayout = TileLayout(2,2,16,16)
    val tile1 = MultibandTile(band1,band2)
    val tile2 = MultibandTile(band3,band4)

    val crs = CRS.fromEpsgCode(32631)
    val extent = Extent(500000.00, 5650000.00, 507000.00, 5660950.00)
    val extentLatLng = extent.reproject(crs,LatLng)

    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extentLatLng), tilingFactor = 2)
    val cube2: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, Raster(tile2, extent), tileLayout, crs)
    val processes = new OpenEOProcesses()
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = processes.mergeCubes_SpaceTime_Spatial(ContextRDD(processes.applySpacePartitioner(cube1,cube1.metadata.bounds.get),cube1.metadata), cube2, "mean",swapOperands = false)

    val difference = extent.compare(merged.metadata.layoutExtent)
    assertEquals(merged.metadata.extent, extentLatLng)
    assertEquals(merged.metadata.crs, LatLng)

    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(7, item._2.band(0).get(0, 0))
      assertEquals(3, item._2.band(1).get(0, 0))
    }
  }

  /**
   * Wraps a SpaceTimeKey cube with a fresh partitioner using the given index, so we can
   * exercise mergeCubes_SpaceTime_Spatial with different partitioner index implementations
   * on the left (SpaceTimeKey) input.
   */
  private def repartitionWithIndex(cube: MultibandTileLayerRDD[SpaceTimeKey], index: geotrellis.spark.partition.PartitionerIndex[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val kb: Bounds[SpaceTimeKey] = cube.metadata.getComponent[Bounds[SpaceTimeKey]]
    val partitioner = SpacePartitioner[SpaceTimeKey](kb)(implicitly, implicitly, index)
    ContextRDD(cube.partitionBy(partitioner), cube.metadata)
  }

  private def withPartitionerVariant(cube: MultibandTileLayerRDD[SpaceTimeKey], variant: String): MultibandTileLayerRDD[SpaceTimeKey] = {
    val allKeys = cube.map(_._1).distinct().collect()
    variant match {
      case "configurable" =>
        repartitionWithIndex(cube, new ConfigurableSpaceTimePartitioner(indexReduction = 0))
      case "byTile" =>
        repartitionByTile(cube, allKeys.map(_.spatialKey).distinct.toSeq)
      case "sparseWithKeys" =>
        val indices = allKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
        repartitionWithIndex(cube, new SparseSpaceTimePartitioner(indices, 0, theKeys = Some(allKeys)))
      case "sparseNoKeys" =>
        val indices = allKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
        repartitionWithIndex(cube, new SparseSpaceTimePartitioner(indices, 0, theKeys = None))
      case other =>
        fail(s"Unknown partitioner variant: $other")
    }
  }

  /** All RDD ids reachable from `rdd` (its full lineage, including itself). */
  private def lineageIds(rdd: RDD[_]): Set[Int] = {
    val visited = mutable.Set[Int]()
    def go(r: RDD[_]): Unit = if (visited.add(r.id)) r.dependencies.foreach(d => go(d.rdd))
    go(rdd)
    visited.toSet
  }

  /** Depth-first search of `rdd`'s lineage for a SpatialToSpacetimeJoinRdd instance, if any. */
  private def findJoinRdd(rdd: RDD[_]): Option[SpatialToSpacetimeJoinRdd[_]] = {
    val visited = mutable.Set[Int]()
    val stack = mutable.Stack[RDD[_]](rdd)
    while (stack.nonEmpty) {
      val r = stack.pop()
      if (visited.add(r.id)) {
        r match {
          case j: SpatialToSpacetimeJoinRdd[_] => return Some(j)
          case _ => r.dependencies.foreach(d => stack.push(d.rdd))
        }
      }
    }
    None
  }

  /**
   * Asserts the shuffle/lineage characteristics that mergeCubes_SpaceTime_Spatial is expected
   * to produce for a given left-cube partitioner `variant`:
   *
   *  - "configurable": the left cube's index is already a ConfigurableSpaceTimePartitioner, so
   *    SpatialToSpacetimeJoinRdd re-uses the left cube unchanged (no re-partition/shuffle of the
   *    left side) and joins it to the right cube using its custom narrow Dependency machinery.
   *  - "sparseNoKeys": SparseSpaceTimePartitioner without known keys can't be reused, so
   *    SpatialToSpacetimeJoinRdd is still used, but the left cube first needs an extra shuffle to
   *    a ConfigurableSpaceTimePartitioner.
   *  - "byTile" / "sparseWithKeys": leftJoinSpacetimeSpatial takes the plain-join fast path; no
   *    SpatialToSpacetimeJoinRdd is created at all, and the left cube's own partitioner/index is
   *    preserved as-is (only the right, spatial cube gets shuffled to align with it).
   */
  private def assertShuffleBehaviour(variant: String, leftCube: MultibandTileLayerRDD[SpaceTimeKey], merged: RDD[_]): Unit = {
    val leftLineage = lineageIds(leftCube)
    val leftIndexClass = leftCube.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.getClass
    val mergedIndexClass = merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.getClass

    val joinRddOpt = findJoinRdd(merged)

    variant match {
      case "configurable" =>
        val j = joinRddOpt.getOrElse(fail("expected a SpatialToSpacetimeJoinRdd in the lineage"))
        assertTrue(leftLineage.contains(j.spatiallyPartitionedRdd.id),
          "left cube should be reused as-is (no extra shuffle) when its index is already Configurable")
        assertEquals(leftIndexClass, mergedIndexClass, "left partitioner index class should be preserved")

        val deps = j.dependencies
        assertEquals(2, deps.size, "SpatialToSpacetimeJoinRdd should have exactly 2 dependencies")
        assertTrue(deps.forall(_.isInstanceOf[NarrowDependency[_]]),
          "both dependencies of SpatialToSpacetimeJoinRdd must be narrow: it should never shuffle the left cube itself")
        assertFalse(deps.exists(_.isInstanceOf[ShuffleDependency[_, _, _]]),
          "no ShuffleDependency should be directly attached to SpatialToSpacetimeJoinRdd")
        assertTrue(deps.exists(_.isInstanceOf[OneToOneDependency[_]]),
          "the (already-partitioned) left cube must be wired in via a OneToOneDependency")

        val spatialDep = deps.find(_.getClass.getSimpleName == "SpatialDependency")
          .getOrElse(fail("expected the custom SpatialDependency among SpatialToSpacetimeJoinRdd's dependencies"))
          .asInstanceOf[NarrowDependency[_]]
        // Every output partition of the join must map to exactly one partition of the (broadcast-like)
        // spatially-reshuffled right-hand side: this is the core narrow-dependency contract.
        for (p <- j.partitions.indices) {
          assertEquals(1, spatialDep.getParents(p).size,
            s"SpatialDependency.getParents($p) should resolve to exactly one parent partition")
        }

      case "sparseNoKeys" =>
        val j = joinRddOpt.getOrElse(fail("expected a SpatialToSpacetimeJoinRdd in the lineage"))
        assertFalse(leftLineage.contains(j.spatiallyPartitionedRdd.id),
          "left cube should have been re-partitioned (extra shuffle) since its index isn't reusable")
        assertNotEquals(leftIndexClass, mergedIndexClass,
          "the re-partition should have replaced the original index with a ConfigurableSpaceTimePartitioner")
        assertEquals(classOf[ConfigurableSpaceTimePartitioner], mergedIndexClass)

      case "byTile" | "sparseWithKeys" =>
        assertTrue(joinRddOpt.isEmpty,
          "the plain-join fast path should not construct a SpatialToSpacetimeJoinRdd")
        assertEquals(leftIndexClass, mergedIndexClass,
          "left partitioner index class should be preserved by the plain-join fast path")

      case other =>
        fail(s"Unknown partitioner variant: $other")
    }
  }

  /**
   * Covers mergeCubes_SpaceTime_Spatial (and the underlying leftJoinSpacetimeSpatial join)
   * across the different SpacePartitioner index implementations that can occur on the
   * left (SpaceTimeKey) cube: ConfigurableSpaceTimePartitioner, ByTileSpacetimePartitioner,
   * and SparseSpaceTimePartitioner with and without known keys.
   *
   * The left cube is a dense/continuous 4x4 grid (16 spatial keys), while the right
   * (spatial) cube only has values for a sparse, non-adjacent subset of those spatial keys.
   * This verifies that all left spacetime keys are preserved in the result (left outer join
   * semantics): keys with a matching right spatial key get the overlap resolver applied, while
   * keys without a match on the right simply keep their left-hand values unchanged, regardless
   * of the left partitioner implementation.
   */
  @ParameterizedTest
  @MethodSource(Array("mergeCubesSpaceTimeSpatialPartitionerVariants"))
  def testMergeCubeSpaceTimeSpatialPartialOverlap(variant: String): Unit = {
    val leftBand1: ByteArrayTile = ByteArrayTile.fill(10.toByte, 256, 256)
    val leftBand2: ByteArrayTile = ByteArrayTile.fill(20.toByte, 256, 256)
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z")
    val leftCubeBase: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] =
      buildSpatioTemporalDataCube(util.Arrays.asList(leftBand1, leftBand2), dates, tilingFactor = 4)

    val allLeftSpatialKeys = leftCubeBase.map(_._1.spatialKey).distinct().collect().toSet
    assertEquals(16, allLeftSpatialKeys.size) // sanity check: dense/continuous 4x4 grid

    val rightBand1: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val rightBand2: ByteArrayTile = ByteArrayTile.fill(4.toByte, 256, 256)
    val fullRight: MultibandTileLayerRDD[SpatialKey] =
      TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(rightBand1, rightBand2), leftCubeBase.metadata.tileLayout)

    // Sparse, non-adjacent subset of the left grid: the right cube does NOT fully overlap the left cube.
    val desiredRightKeys = Set(SpatialKey(0, 0), SpatialKey(1, 1), SpatialKey(2, 3), SpatialKey(3, 0))
    assertTrue(desiredRightKeys.subsetOf(allLeftSpatialKeys))
    val sparseRight: MultibandTileLayerRDD[SpatialKey] = fullRight.withContext(_.filter { case (k, _) => desiredRightKeys.contains(k) })

    val leftCube = withPartitionerVariant(leftCubeBase, variant)

    val processes = new OpenEOProcesses()
    val merged = processes.mergeCubes_SpaceTime_Spatial(leftCube, sparseRight, "subtract", swapOperands = false)

    // Strategy 1: statically inspect the RDD lineage/dependency chain to verify that
    // shuffle-avoiding partitioner variants really do avoid shuffling the left cube, and that
    // SpatialToSpacetimeJoinRdd's custom narrow Dependency is wired up correctly when it's used.
    assertShuffleBehaviour(variant, leftCube, merged)

    // Strategy 2: explicitly verify the overarching partitioner-index invariant across all
    // variants: the left cube's index class must be retained in the merged result, EXCEPT for
    // "sparseNoKeys", whose index (SparseSpaceTimePartitioner without known keys) can't be
    // reused and is therefore replaced (with a ConfigurableSpaceTimePartitioner).
    val leftIndexClass = leftCube.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.getClass
    val mergedIndexClass = merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.getClass
    if (variant == "sparseNoKeys") {
      assertNotEquals(leftIndexClass, mergedIndexClass,
        s"variant '$variant': partitioner index class should NOT be retained (its index isn't reusable)")
    } else {
      assertEquals(leftIndexClass, mergedIndexClass,
        s"variant '$variant': partitioner index class should be retained as-is")
    }

    val collected = merged.collect()

    // All left spacetime keys must be preserved in the result, regardless of right-side overlap.
    assertEquals(allLeftSpatialKeys.size * dates.size, collected.length)
    assertEquals(allLeftSpatialKeys, collected.map(_._1.spatialKey).toSet)

    for ((key, tile) <- collected) {
      assertEquals(2, tile.bandCount)
      if (desiredRightKeys.contains(key.spatialKey)) {
        // Overlapping keys: the overlap resolver ("subtract") is applied.
        assertEquals(10 - 3, tile.band(0).get(0, 0))
        assertEquals(20 - 4, tile.band(1).get(0, 0))
      } else {
        // Non-overlapping keys: the left-hand values are preserved unchanged.
        assertEquals(10, tile.band(0).get(0, 0))
        assertEquals(20, tile.band(1).get(0, 0))
      }
    }
  }


  @Test def testMergeCubeSpaceTimeSpatialPartialOverlapNoOp(): Unit = {
    val leftBand1: ByteArrayTile = ByteArrayTile.fill(10.toByte, 256, 256)
    val leftBand2: ByteArrayTile = ByteArrayTile.fill(20.toByte, 256, 256)
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z")
    val leftCubeBase: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] =
      buildSpatioTemporalDataCube(util.Arrays.asList(leftBand1, leftBand2), dates, tilingFactor = 4)

    val allLeftSpatialKeys = leftCubeBase.map(_._1.spatialKey).distinct().collect().toSet
    assertEquals(16, allLeftSpatialKeys.size) // sanity check: dense/continuous 4x4 grid

    val rightBand1: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val rightBand2: ByteArrayTile = ByteArrayTile.fill(4.toByte, 256, 256)
    val fullRight: MultibandTileLayerRDD[SpatialKey] =
      TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(rightBand1, rightBand2), leftCubeBase.metadata.tileLayout)

    // Sparse, non-adjacent subset of the left grid: the right cube does NOT fully overlap the left cube.
    val desiredRightKeys = Set(SpatialKey(0, 0), SpatialKey(1, 1), SpatialKey(2, 3), SpatialKey(3, 0))
    assertTrue(desiredRightKeys.subsetOf(allLeftSpatialKeys))
    val sparseRight: MultibandTileLayerRDD[SpatialKey] = fullRight.withContext(_.filter { case (k, _) => desiredRightKeys.contains(k) })



    val processes = new OpenEOProcesses()
    val merged = processes.mergeCubes_SpaceTime_Spatial(leftCubeBase, sparseRight, null, swapOperands = false)


    val collected = merged.collect()

    // All left spacetime keys must be preserved in the result, regardless of right-side overlap.
    assertEquals(allLeftSpatialKeys.size * dates.size, collected.length)
    assertEquals(allLeftSpatialKeys, collected.map(_._1.spatialKey).toSet)

    for ((key, tile) <- collected) {
      assertEquals(4, tile.bandCount)
      if (desiredRightKeys.contains(key.spatialKey)) {
        // Overlapping keys: the overlap resolver ("subtract") is applied.
        assertEquals(10 , tile.band(0).get(0, 0))
        assertEquals(20, tile.band(1).get(0, 0))
        assertEquals(3, tile.band(2).get(0, 0))
        assertEquals(4, tile.band(3).get(0, 0))
      } else {
        // Non-overlapping keys: the left-hand values are preserved unchanged.
        assertEquals(10, tile.band(0).get(0, 0))
        assertEquals(20, tile.band(1).get(0, 0))
        assertTrue( tile.band(2).getDouble(0, 0).isNaN)
        assertTrue( tile.band(3).getDouble(0, 0).isNaN)
      }
    }
  }

  @Test def testMergeCubeFullOverlapNoOp(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(1.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(4.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, null)
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(4, item._2.bandCount)
      assertEquals(1, item._2.band(0).get(0, 0))
      assertEquals(2, item._2.band(1).get(0, 0))
      assertEquals(3, item._2.band(2).get(0, 0))
      assertEquals(4, item._2.band(3).get(0, 0))
    }
  }

  @Test def testMergeCubeFullOverlapDifference(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "subtract")
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(-(3), item._2.band(0).get(0, 0))
      assertEquals(-(5), item._2.band(1).get(0, 0))
    }
  }

  @Test def testMergeCubeFullOverlapMean(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(4.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(6.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "mean")
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      // mean(2, 6) = 4, mean(4, 8) = 6
      assertEquals(4, item._2.band(0).get(0, 0))
      assertEquals(4, item._2.band(0).get(128, 128))
      assertEquals(6, item._2.band(1).get(0, 0))
      assertEquals(6, item._2.band(1).get(128, 128))
    }
  }

  @Test def testMergeCubeDifferenceExtentSpaceTimeSpaceTime(): Unit = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))

    val extent1 = Extent(3.00, 51.00, 3.10, 51.10)
    val extent2 = Extent(3.05, 51.05, 3.15, 51.15)

    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extent1), tilingFactor = 2)
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extent2), tilingFactor = 2)
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "mean")
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect.distinct
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      item match {
        case (SpaceTimeKey(0,0,t), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case (SpaceTimeKey(0,1,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(0,2,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,0,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,1,t), tile) =>
          assertEquals(7, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(1,2,t), tile) =>
          assertEquals(5, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,0,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,1,t), tile) =>
          assertEquals(9, tile.band(0).get(0, 0))
          assertEquals(3, tile.band(1).get(0, 0))
        case (SpaceTimeKey(2,2,t), tile) =>
          assertEquals(0, tile.band(0).get(0, 0).toByte)
          assertEquals(0, tile.band(1).get(0, 0).toByte)
        case _ => fail("Unexpected spatial key")
      }
    }
  }

  @Test def testMergeCubeDifferenceCRS_SpaceTimeSpaceTime(): Unit = {
    val band1 = ByteArrayTile.fill(5.toByte, 32, 32).withNoData(Some(0.toByte))
    val band2 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))
    val band3 = ByteArrayTile.fill(9.toByte, 32, 32).withNoData(Some(0.toByte))
    val band4 = ByteArrayTile.fill(3.toByte, 32, 32).withNoData(Some(0.toByte))

    val tileLayout = TileLayout(2,2,16,16)
    val tile1 = MultibandTile(band1,band2)
    val tile2 = MultibandTile(band3,band4)

    val crs = CRS.fromEpsgCode(32631)
    val extent = Extent(500000.00, 5650000.00, 507000.00, 5660950.00)
    val extentLatLng = extent.reproject(crs,LatLng)

    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extentLatLng), tilingFactor = 2)
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"), Some(extent), tilingFactor = 2, crs)
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "mean")

    val difference = extent.compare(merged.metadata.layoutExtent)
    assertEquals(merged.metadata.extent, extentLatLng)
    assertEquals(merged.metadata.crs, LatLng)

    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(7, item._2.band(0).get(0, 0))
      assertEquals(3, item._2.band(1).get(0, 0))
    }
  }

  @Test def testMergeCubeMeanNoDataHandling(): Unit = {
    // tile with NoData at (0, 1)
    val tileWithNoData: MutableArrayTile = ByteArrayTile.fill(4.toByte, 256, 256)
    tileWithNoData.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(tileWithNoData)

    val plainTile: MutableArrayTile = ByteArrayTile.fill(6.toByte, 256, 256)
    val plainLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(plainTile)

    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(tileLayerRDD, plainLayerRDD, "mean")
    val firstTile: MultibandTile = merged.toJavaRDD.take(1).get(0)._2
    // mean(4, 6) = 5 for normal cells
    assertEquals(5, firstTile.band(0).get(0, 0))
    // when one value is NoData, return the other
    assertEquals(6, firstTile.band(0).get(0, 1))
  }

  @Test def testMergeCubeOverlapBandMismatch(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(cube1, cube2, "subtract")
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect) {
      assertEquals(2, item._2.bandCount)
      assertEquals(-(3), item._2.band(0).get(0, 0))
      assertEquals(-(5), item._2.band(1).get(0, 0))
    }
  }

  @Test def testMergeCubesBadOperator(): Unit = {

    val zeroTile: MutableArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    zeroTile.set(0, 0, 1)
    zeroTile.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(zeroTile)
    try {
      new OpenEOProcesses().mergeCubes(tileLayerRDD, tileLayerRDD, "unsupported")
      fail("Should have thrown an exception.")
    } catch {
      case e: UnsupportedOperationException =>

    }
  }

  @Test def testMergeSparseRDD(): Unit = {
    val idx1 = Seq( SpatialKey(3, 1), SpatialKey(7, 2))
    val sparseLayer1 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx1)
    val c1Keys = sparseLayer1.map(_._1.spatialKey).distinct().collect()
    print(c1Keys)
    val idx2 = Seq( SpatialKey(3, 1), SpatialKey(6, 2), SpatialKey(1, 3))
    val sparseLayer2 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx2)
    val merged = new OpenEOProcesses().mergeCubes(sparseLayer1,sparseLayer2,operator=null)
    val localTiles = merged.collect()
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[SpaceTimeKey]])
    assertTrue(merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.isInstanceOf[SparseSpaceTimePartitioner])
    assertEquals((idx1++idx2).toSet,localTiles.map(_._1.spatialKey).toSet)
  }

  @Test def testMergeSparseRDDByTile(): Unit = {
    val idx1 = Seq( SpatialKey(3, 1), SpatialKey(7, 2))
    val sparseLayer1 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx1)
    val c1Keys = sparseLayer1.map(_._1.spatialKey).distinct().collect()
    val idx2 = Seq( SpatialKey(3, 1), SpatialKey(6, 2), SpatialKey(1, 3))
    val sparseLayer2 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx2)

    val repart1 = repartitionByTile(sparseLayer1, idx1)
    assertTrue(repart1.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.isInstanceOf[ByTileSpacetimePartitioner])
    val merged = new OpenEOProcesses().mergeCubes(repart1,repartitionByTile(sparseLayer2,idx2),operator=null)
    val localTiles = merged.collect()
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[SpaceTimeKey]])
    val index = merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    assertTrue(index.isInstanceOf[ByTileSpacetimePartitioner])
    assertEquals((idx1++idx2).toSet,localTiles.map(_._1.spatialKey).toSet)
    assertEquals((idx1++idx2).distinct.sorted.toList,index.asInstanceOf[SpatialKeysProvider].spatialKeys.get.toList)
  }

  private def repartitionByTile(cube:MultibandTileLayerRDD[SpaceTimeKey], keys: Seq[SpatialKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val kb: Bounds[SpaceTimeKey] = cube.metadata.getComponent[Bounds[SpaceTimeKey]]
    val p = SpacePartitioner[SpaceTimeKey](kb)(implicitly, implicitly, new ByTileSpacetimePartitioner(Some(keys.toArray)))
    ContextRDD(p(cube),cube.metadata)
  }

  @Test def testMergeSparseRDDDifferentCrs(): Unit = {
    val idx1 = Seq( SpatialKey(3, 1), SpatialKey(7, 2))
    val sparseLayer1 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx1)
    val c1Keys = sparseLayer1.map(_._1.spatialKey).distinct().collect()
    print(c1Keys)
    val sparseLayer2 = LayerFixtures.sentinel2B04LayerSparse
    assertNotEquals(sparseLayer1.metadata.crs,sparseLayer2.metadata.crs)
    val merged = new OpenEOProcesses().mergeCubes(sparseLayer1,sparseLayer2,operator=null)
    val localTiles = merged.collect()
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[SpaceTimeKey]])
    assertTrue(merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.isInstanceOf[SparseSpaceTimePartitioner])
    assertEquals(Set(SpatialKey(3,1), SpatialKey(7,2), SpatialKey(4,0)),localTiles.map(_._1.spatialKey).toSet)
  }

  @Test def testMergeSparseRDDWithPartitionerNone(): Unit = {
    val idx1 = Seq( SpatialKey(3, 1), SpatialKey(7, 2))

    val sparseLayer1 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx1)
    val c1Keys = sparseLayer1.map(_._1.spatialKey).distinct().collect()
    print(c1Keys)
    val idx2 = Seq( SpatialKey(3, 1), SpatialKey(6, 2), SpatialKey(1, 3))
    val collection = aSpacetimeTileLayerRdd(8,4,4,crs = CRS.fromName("EPSG:4087"))
    val sparseLayer2 = collection._1.withContext{_.filter(t => idx2.contains(t._1.spatialKey))}
    assertTrue(sparseLayer2.partitioner.isEmpty)
    val merged = new OpenEOProcesses().mergeCubes(sparseLayer1,sparseLayer2,operator=null)
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[SpaceTimeKey]])
  }

  @Test def testMergeComposites(): Unit = {
    val band1: ByteArrayTile = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2: ByteArrayTile = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3: ByteArrayTile = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4: ByteArrayTile = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-03T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-02T00:00:00Z", "2020-02-02T00:00:00Z"))

    val startDate = ZonedDateTime.parse("2020-01-01T00:00:00Z")
    val intervals = Range(0, 3).flatMap { r => Seq(startDate.plusDays(10L * r), startDate.plusDays(10L * (r + 1))) }.map(DateTimeFormatter.ISO_INSTANT.format(_))
    val labels = Range(0, 3).map { r => DateTimeFormatter.ISO_INSTANT.format(startDate.plusDays(10L * r)) }

    val p = new OpenEOProcesses()
    val medianProcess = TestOpenEOProcessScriptBuilder.createMedian(true,cube1.metadata.cellType)
    assertEquals(cube1.metadata.cellType,medianProcess.getOutputCellType())
    val composite1 = p.aggregateTemporal(cube1,intervals.asJava,labels.asJava,medianProcess, java.util.Collections.emptyMap())
    val composite2 = p.aggregateTemporal(cube2,intervals.asJava,labels.asJava,medianProcess, java.util.Collections.emptyMap())
    val merged = p.mergeCubes(p.filterEmptyTile(composite1), p.filterEmptyTile(composite2), operator = null)
    val expectedKey = SpaceTimeKey(0,0,1577836800000L)
    val localTiles = merged.filter(_._1==expectedKey).collect()
    val c1Tiles = composite1.filter(_._1==expectedKey).collect()
    val c2Tiles = composite2.filter(_._1==expectedKey).collect()
    assertEquals(1,localTiles.length)
    assertEquals(1,c1Tiles.length)
    assertEquals(1,c2Tiles.length)
    assertEquals(localTiles(0)._2, MultibandTile(c1Tiles(0)._2.bands ++ c2Tiles(0)._2.bands))
  }

  @Test def testMergeCompositesWithFailOnce(): Unit = {
    val band1 = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2 = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3 = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4 = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-03T00:00:00Z", "2020-02-02T00:00:00Z"), tilingFactor = 2)
    val cube2: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-01-02T00:00:00Z", "2020-02-02T00:00:00Z"), tilingFactor = 2)

    val startDate = ZonedDateTime.parse("2020-01-01T00:00:00Z")
    val intervals = Range(0, 3).flatMap { r => Seq(startDate.plusDays(10L * r), startDate.plusDays(10L * (r + 1))) }.map(DateTimeFormatter.ISO_INSTANT.format(_))
    val labels = Range(0, 3).map { r => DateTimeFormatter.ISO_INSTANT.format(startDate.plusDays(10L * r)) }

    case class StageExecution(stageId: Int, attemptNumber: Int, name: String, rddIds: Set[Int], failureReason: Option[String])
    case class TaskExecution(stageId: Int, stageAttemptNumber: Int, partitionId: Int, attemptNumber: Int, successful: Boolean, reason: String)
    val submittedStages = new ConcurrentLinkedQueue[StageExecution]()
    val completedStages = new ConcurrentLinkedQueue[StageExecution]()
    val endedTasks = new ConcurrentLinkedQueue[TaskExecution]()
    def toExecution(info: org.apache.spark.scheduler.StageInfo) =
      StageExecution(info.stageId, info.attemptNumber(), info.name, info.rddInfos.map(_.id).toSet, info.failureReason)
    val listener = new SparkListener {
      override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit =
        submittedStages.add(toExecution(stageSubmitted.stageInfo))

      override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit =
        completedStages.add(toExecution(stageCompleted.stageInfo))

      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
        val info = taskEnd.taskInfo
        endedTasks.add(TaskExecution(taskEnd.stageId, taskEnd.stageAttemptId, info.partitionId, info.attemptNumber,
          info.successful, taskEnd.reason.toString))
      }
    }

    sc.addSparkListener(listener)
    try {
      val p = new OpenEOProcesses()
      val medianProcess = TestOpenEOProcessScriptBuilder.createMedian(true,cube1.metadata.cellType)
      assertEquals(cube1.metadata.cellType,medianProcess.getOutputCellType())
      val composite1 = p.aggregateTemporal(cube1,intervals.asJava,labels.asJava,medianProcess, java.util.Collections.emptyMap())
      val composite2 = p.aggregateTemporal(cube2,intervals.asJava,labels.asJava,medianProcess, java.util.Collections.emptyMap())
      val merged = p.mergeCubes(p.filterEmptyTile(composite1), p.filterEmptyTile(composite2), operator = null)
      val mergeAttempt = p.failOnce(merged)
      val expectedKey = SpaceTimeKey(0,0,1577836800000L)
      val localTiles = mergeAttempt.filter(_._1==expectedKey).collect()
      val c1Tiles = composite1.filter(_._1==expectedKey).collect()
      val c2Tiles = composite2.filter(_._1==expectedKey).collect()

      // Listener events are delivered asynchronously.
      SparkTestHelper.waitUntilListenerBusEmpty(sc)
      val submitted = submittedStages.iterator().asScala.toSeq
      val completed = completedStages.iterator().asScala.toSeq
      val tasks = endedTasks.iterator().asScala.toSeq
      completed.foreach(s => println(s"Stage ${s.stageId}.${s.attemptNumber} '${s.name}' rdds=${s.rddIds.toSeq.sorted.mkString(",")} failure=${s.failureReason.getOrElse("-")}"))
      tasks.filterNot(_.successful).foreach(t => println(s"Failed task: stage ${t.stageId}.${t.stageAttemptNumber} partition ${t.partitionId} attempt ${t.attemptNumber}: ${t.reason}"))

      def stagesTouching(rddId: Int) = submitted.filter(_.rddIds.contains(rddId))
      assertTrue(stagesTouching(composite1.id).nonEmpty, "aggregateTemporal stages of composite1 should be tracked")
      assertTrue(stagesTouching(composite2.id).nonEmpty, "aggregateTemporal stages of composite2 should be tracked")

      // A failed task is retried within the same stage attempt, so the merge stage is not resubmitted.
      val mergeStages = stagesTouching(mergeAttempt.id)
      assertEquals(Seq(0), mergeStages.map(_.attemptNumber))
      val mergeStageId = mergeStages.head.stageId
      assertTrue(completed.exists(s => s.stageId == mergeStageId && s.failureReason.isEmpty), "The merge stage should succeed")

      val mergeTasks = tasks.filter(_.stageId == mergeStageId)
      val failedMergeTasks = mergeTasks.filterNot(_.successful)
      assertEquals(Seq((0, 0)), failedMergeTasks.map(t => (t.partitionId, t.attemptNumber)),
        "Only the first attempt of the task for partition 0 should fail")
      assertTrue(failedMergeTasks.head.reason.contains(classOf[OpenEOProcesses.FailOnceException].getName))
      assertTrue(mergeTasks.exists(t => t.successful && t.partitionId == 0 && t.attemptNumber == 1),
        "The task for partition 0 should be retried successfully")

      assertEquals(1,localTiles.length)
      assertEquals(1,c1Tiles.length)
      assertEquals(1,c2Tiles.length)
      assertEquals(localTiles(0)._2, MultibandTile(c1Tiles(0)._2.bands ++ c2Tiles(0)._2.bands))
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  @Test def testMergeCubesOverlapDivideGivesFloats(): Unit = {
    val band1 = ByteArrayTile.fill(2.toByte, 256, 256)
    val band2 = ByteArrayTile.fill(3.toByte, 256, 256)
    val band3 = ByteArrayTile.fill(5.toByte, 256, 256)
    val band4 = ByteArrayTile.fill(8.toByte, 256, 256)
    val cube1 = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1, band2), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2 = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band3, band4), Seq("2020-02-02T00:00:00Z", "2020-03-03T00:00:00Z"))

    val merged = new OpenEOProcesses().mergeCubes(cube1, cube2, "divide")

    assertTrue(merged.metadata.cellType.isFloatingPoint, s"divide should result in floats, got ${merged.metadata.cellType}")
    for ((key, tile) <- merged.collect()) {
      assertEquals(merged.metadata.cellType, tile.cellType)
      key.time.getMonthValue match {
        case 1 =>
          assertEquals(2.0, tile.band(0).getDouble(0, 0), 1e-6)
          assertEquals(3.0, tile.band(1).getDouble(0, 0), 1e-6)
        case 2 =>
          assertEquals(0.4, tile.band(0).getDouble(0, 0), 1e-6)
          assertEquals(0.375, tile.band(1).getDouble(0, 0), 1e-6)
        case _ =>
          assertEquals(5.0, tile.band(0).getDouble(0, 0), 1e-6)
          assertEquals(8.0, tile.band(1).getDouble(0, 0), 1e-6)
      }
    }
  }

  @Test def testMergeCubesOverlapNoDataHandling_SpatialSpatial(): Unit = {
    val left = ShortArrayTile.fill(10, 16, 16)
    left.set(0, 0, NODATA)
    val right = ShortArrayTile.fill(4, 16, 16)
    right.set(1, 0, NODATA)
    val cube1 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(left), TileLayout(2, 2, 8, 8))
    val cube2 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(right), cube1.metadata.tileLayout)
    val processes = new OpenEOProcesses()
    val nd = Double.NaN

    // expected values at (0, 0): left nodata, (1, 0): right nodata, (5, 5): both valid (left = 10, right = 4)
    val expectations = Seq(
      "add" -> (nd, nd, 14.0),
      "subtract" -> (nd, nd, 6.0),
      "divide" -> (nd, nd, 2.5),
      "sum" -> (4.0, 10.0, 14.0),
      "max" -> (4.0, 10.0, 10.0),
      "min" -> (4.0, 10.0, 4.0),
      "mean" -> (4.0, 10.0, 7.0),
      "multiply" -> (nd, nd, 40.0),
      "product" -> (nd, nd, 40.0)
    )

    for ((operator, (leftNoData, rightNoData, bothValid)) <- expectations) {
      val mergedTile = processes.mergeSpatialCubes(cube1, cube2, operator).stitch().tile.band(0)

      for (((col, row), expected) <- Seq((0, 0) -> leftNoData, (1, 0) -> rightNoData, (5, 5) -> bothValid)) {
        val actual = mergedTile.getDouble(col, row)
        if (expected.isNaN) assertTrue(isNoData(actual), s"$operator: expected nodata at ($col, $row), got $actual")
        else assertEquals(expected, actual, 1e-6, s"$operator: mismatch at ($col, $row)")
      }
    }
  }

  @Test def testMergeCubesOverlapLogicalOperators_SpatialSpatial(): Unit = {
    // left is 1 in columns 0-7, right is 1 in rows 0-7, both are 0 elsewhere; left has nodata at (15, 15)
    val left = ByteArrayTile.empty(16, 16)
    val right = ByteArrayTile.empty(16, 16)
    for (col <- 0 until 16; row <- 0 until 16) {
      left.set(col, row, if (col < 8) 1 else 0)
      right.set(col, row, if (row < 8) 1 else 0)
    }
    left.set(15, 15, NODATA)
    val cube1 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(left), TileLayout(2, 2, 8, 8))
    val cube2 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(right), cube1.metadata.tileLayout)
    val processes = new OpenEOProcesses()

    // expected values at (0, 0): 1/1, (0, 8): 1/0, (8, 0): 0/1, (8, 8): 0/0, (15, 15): nodata/0
    val expectations = Seq(
      "and" -> Seq(1, 0, 0, 0, NODATA),
      "or" -> Seq(1, 1, 1, 0, NODATA),
      "xor" -> Seq(0, 1, 1, 0, NODATA)
    )
    val pixels = Seq((0, 0), (0, 8), (8, 0), (8, 8), (15, 15))

    for ((operator, expectedValues) <- expectations) {
      val mergedTile = processes.mergeSpatialCubes(cube1, cube2, operator).stitch().tile.band(0)
      for (((col, row), expected) <- pixels.zip(expectedValues)) {
        assertEquals(expected, mergedTile.get(col, row), s"$operator: mismatch at ($col, $row)")
      }
    }
  }

  @Test def testMergeCubesOverlapMissingAndEmptyTiles_SpatialSpatial(): Unit = {
    val cube1 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(ShortArrayTile.fill(10, 16, 16)), TileLayout(2, 2, 8, 8))
    val fullCube2 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(ShortArrayTile.fill(4, 16, 16)), cube1.metadata.tileLayout)
    // right cube: tile (0, 0) has no bands, tile (1, 1) is missing
    val cube2 = ContextRDD(
      fullCube2
        .filter { case (key, _) => key != SpatialKey(1, 1) }
        .map { case (key, tile) => if (key == SpatialKey(0, 0)) (key, new EmptyMultibandTile(tile.cols, tile.rows, tile.cellType): MultibandTile) else (key, tile) },
      fullCube2.metadata)

    val merged = new OpenEOProcesses().mergeSpatialCubes(cube1, cube2, "divide")

    assertTrue(merged.metadata.cellType.isFloatingPoint, s"divide should result in floats, got ${merged.metadata.cellType}")
    val tiles = merged.collect().toMap
    assertEquals(4, tiles.size)
    for ((key, tile) <- tiles) {
      assertEquals(merged.metadata.cellType, tile.cellType, s"cell type of tile $key")
      assertEquals(1, tile.bandCount)
      val expected = if (key == SpatialKey(0, 0) || key == SpatialKey(1, 1)) 10.0 else 2.5
      assertEquals(expected, tile.band(0).getDouble(0, 0), 1e-6, s"value of tile $key")
    }
  }

  @Test def testMergeCubesOverlap_SpaceTimeSpatialSwapped(): Unit = {
    val band1 = ByteArrayTile.fill(2.toByte, 256, 256)
    val band3 = ByteArrayTile.fill(5.toByte, 256, 256)
    val cube1 = LayerFixtures.buildSpatioTemporalDataCube(util.Arrays.asList(band1), Seq("2020-01-01T00:00:00Z", "2020-02-02T00:00:00Z"))
    val cube2 = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc, MultibandTile(band3), cube1.metadata.tileLayout)

    val processes = new OpenEOProcesses()
    val merged = processes.mergeCubes_SpaceTime_Spatial(ContextRDD(processes.applySpacePartitioner(cube1, cube1.metadata.bounds.get), cube1.metadata), cube2, "subtract", swapOperands = true)
    assertEquals(2, merged.count())
    for ((_, tile) <- merged.collect()) {
      // swapped: x is the spatial cube
      assertEquals(3, tile.band(0).get(0, 0))
    }
  }

}
