package org.openeo.geotrellis

import geotrellis.layer.{SpaceTimeKey, _}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.spark._
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.util.withGetComponentMethods
import geotrellis.vector.Extent
import org.apache.spark.rdd.{RDD, ShuffledRDD}
import org.apache.spark.scheduler._
import org.apache.spark.{NarrowDependency, SparkConf, SparkContext, SparkTestHelper}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{Arguments, MethodSource, ValueSource}
import org.openeo.geotrellis.GeneralUtils.safeConvert
import org.openeo.geotrellis.LayerFixtures._
import org.openeo.geotrellis.geotiff.saveRDD
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, ConfigurableSpaceTimePartitioner, OpenEORasterCube, OpenEORasterCubeMetadata, SparseSpaceOnlyPartitioner, SparseSpaceTimePartitioner, SparseSpatialPartitioner, SpatialKeysProvider}

import java.nio.file.{Files, Paths}
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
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
    import scala.language.implicitConversions

    case class AggregationVal(fileMarker: String) extends super.Val

    implicit def valueToVal(x: Value): AggregationVal = x.asInstanceOf[AggregationVal]

    val no: AggregationVal = AggregationVal("noAggregate")
    val simple: AggregationVal = AggregationVal("simpleAggregate")
    val extraNoData: AggregationVal = AggregationVal("extraNoDataAggregate")
  }

  def testMergeCubesTiledNoDataArguments: java.util.stream.Stream[Arguments] = util.Arrays.stream((
    for {
      r <- Seq(AggregationType.no, AggregationType.simple, AggregationType.extraNoData)
      g <- Seq(AggregationType.no, AggregationType.simple, AggregationType.extraNoData)
      b <- Seq(AggregationType.no) // No need to run all combinations to test all what is needed
    } yield Arguments.of(r, g, b)
    ).toArray)

  /**
   * Partitioner variants of the left (SpaceTimeKey) cube of mergeCubes_SpaceTime_Spatial, plus
   * "sparseWithKeysRightKeys": a sparse left partitioner with keys and a right cube with a sparse partitioner with keys,
   * so the keys of both cubes are known. Each variant is combined with a right cube that lies within the left cube
   * (rightBeyondLeft = false) and a right cube with keys outside of the left cube (rightBeyondLeft = true).
   */
  def mergeCubesSpaceTimeSpatialPartitionerVariants: java.util.stream.Stream[Arguments] = util.Arrays.stream((for {
    variant <- Seq("configurable", "byTile", "sparseWithKeys", "sparseNoKeys", "sparseWithKeysRightKeys")
    rightBeyondLeft <- Seq(false, true)
  } yield Arguments.of(variant, Boolean.box(rightBeyondLeft))).toArray)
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

    val firstTile: MultibandTile = merged.toJavaRDD().take(1).get(0)._2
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

    val firstTile: MultibandTile = merged.toJavaRDD().take(1).get(0)._2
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
    val celltype: DataType = CellType.fromName("int8raw").withDefaultNoData()
    val zeroTile: MutableArrayTile = ByteArrayTile.fill(0.toByte, 256, 256)
    zeroTile.set(0, 0, 1)
    zeroTile.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(zeroTile)
    val wrappedRDD = new OpenEORasterCube[SpaceTimeKey](tileLayerRDD.rdd,tileLayerRDD.metadata,new OpenEORasterCubeMetadata(Seq("B01","B02")))
    val merged: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(wrappedRDD, tileLayerRDD, null)
    val firstTile: MultibandTile = merged.toJavaRDD().take(1).get(0)._2
    System.out.println("firstTile = " + firstTile)
    assertEquals(4, firstTile.bandCount)
    assertEquals(zeroTile, firstTile.band(0))
    assertEquals(zeroTile, firstTile.band(2))
  }

  @Test def testMergeCubesSumOperator(): Unit = {
    val celltype: DataType = CellType.fromName("int8raw").withDefaultNoData()
    val zeroTile: MutableArrayTile = ByteArrayTile.fill(0.toByte, 256, 256)
    zeroTile.set(0, 0, 1)
    zeroTile.set(0, 1, ByteConstantNoDataCellType.noDataValue)
    val tileLayerRDD: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = tileToSpaceTimeDataCube(zeroTile)
    val mergedOr: ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = new OpenEOProcesses().mergeCubes(tileLayerRDD, tileLayerRDD, "sum")
    val firstTileSum: MultibandTile = mergedOr.toJavaRDD().take(1).get(0)._2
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(5, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(3, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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

    for (item: (SpatialKey, MultibandTile) <- merged.collect()) {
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

    for (item: (SpatialKey, MultibandTile) <- merged.collect()) {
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

    for (item: (SpatialKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: (SpaceTimeKey, MultibandTile)) => p._1.temporalKey).collect().distinct
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    assertKeysInOwnRegion(merged)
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

    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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

  /** RDD ids reachable from `rdd` through narrow dependencies only, i.e. without crossing a shuffle. */
  private def narrowLineageIds(rdd: RDD[_]): Set[Int] = {
    val visited = mutable.Set[Int]()
    def go(r: RDD[_]): Unit = if (visited.add(r.id)) r.dependencies.collect { case d: NarrowDependency[_] => go(d.rdd) }
    go(rdd)
    visited.toSet
  }

  /**
   * Asserts the shuffle/lineage characteristics that mergeCubes_SpaceTime_Spatial is expected to produce for a given
   * left-cube partitioner `variant`. The cubes are joined with a full outer join, SpatialToSpacetimeJoinRdd is not used.
   *
   *  - sparse partitioner with keys and a right cube within the left cube: the timestamps are known from the
   *    partitioner and the partitioner of the left cube covers all keys, so the left cube is joined without a shuffle.
   *    If the right cube extends beyond the left cube, the partitioner is extended, which may or may not change its
   *    regions, so the shuffle is not asserted.
   *  - other variants: the timestamps are unknown, so the left cube is shuffled and the timestamps are read from the
   *    shuffle output, which avoids evaluating the left cube twice.
   */
  private def assertShuffleBehaviour(variant: String, rightBeyondLeft: Boolean, leftCube: MultibandTileLayerRDD[SpaceTimeKey], merged: RDD[_]): Unit = {
    assertTrue(findJoinRdd(merged).isEmpty, "the full outer join should not construct a SpatialToSpacetimeJoinRdd")
    assertTrue(lineageIds(merged).contains(leftCube.id), "the left cube should be part of the lineage")
    variant match {
      case "sparseWithKeys" | "sparseWithKeysRightKeys" =>
        if (!rightBeyondLeft) assertTrue(narrowLineageIds(merged).contains(leftCube.id), "the left cube should be joined without a shuffle")
      case "configurable" | "byTile" | "sparseNoKeys" =>
        assertFalse(narrowLineageIds(merged).contains(leftCube.id), "the left cube should be shuffled")
      case other =>
        fail(s"Unknown partitioner variant: $other")
    }
  }

  /** Asserts that every key is in the partition that its SpacePartitioner assigns to it, and not in an overflow partition. */
  private def assertKeysInOwnRegion(rdd: RDD[(SpaceTimeKey, MultibandTile)]): Unit = {
    val partitioner = rdd.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
    val misplaced = rdd.mapPartitionsWithIndex { (i, it) =>
      it.map(_._1).filter(k => !partitioner.containsKey(k) || partitioner.getPartition(k) != i)
    }.collect()
    assertTrue(misplaced.isEmpty, s"keys outside of the regions of the partitioner ${partitioner.index}: ${misplaced.mkString(", ")}")
  }

  /** Evaluates `f` and returns the descriptions of the Spark jobs that it started. */
  private def jobsStartedBy[T](f: => T): (T, Seq[String]) = {
    val started = new ConcurrentLinkedQueue[String]()
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        val description = Option(jobStart.properties).flatMap(p => Option(p.getProperty("spark.job.description")))
        // stage names hold the call site
        started.add(description.filter(_.startsWith("marker ")).getOrElse(
          s"job ${jobStart.jobId}: ${jobStart.stageInfos.map(_.name).mkString(", ")}"))
      }
    }
    // an earlier test on this thread may have left a job description or call site behind
    sc.setJobDescription(null)
    sc.clearCallSite()
    sc.addSparkListener(listener)
    try {
      val result = f
      // listener events are delivered asynchronously but in order: once the marker job is seen, so are all earlier jobs
      val marker = s"marker ${java.util.UUID.randomUUID()}"
      sc.setJobDescription(marker)
      sc.parallelize(Seq(1)).count()
      sc.setJobDescription(null)
      val deadline = System.currentTimeMillis() + 30000
      while (!started.contains(marker) && System.currentTimeMillis() < deadline) Thread.sleep(10)
      assertTrue(started.contains(marker), "marker job was not observed")
      (result, started.asScala.filterNot(_ == marker).toSeq)
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  /**
   * Full outer join of mergeCubes_SpaceTime_Spatial, for all partitioner variants of the left (SpaceTimeKey) cube:
   * ConfigurableSpaceTimePartitioner, ByTileSpacetimePartitioner, SparseSpaceTimePartitioner with and without keys,
   * and a sparse partitioner with keys on both cubes.
   *
   *  - rightBeyondLeft = false: the left cube is a dense 4x4 grid, the right cube a sparse, non-adjacent subset of it.
   *    The partitioner of the left cube covers all keys, so it is reused where possible.
   *  - rightBeyondLeft = true: the left cube only covers columns 0 and 1 and misses a timestamp at a spatial key that the
   *    right cube has. The partitioner of the result needs to cover these right-only keys, otherwise they end up in an
   *    arbitrary (overflow) partition.
   *
   * In both cases, merging must not start Spark jobs (e.g. to look up keys), and each key of the result gets the overlap
   * resolver ("subtract") if both cubes have it, and the value of the cube that has it otherwise.
   */
  @ParameterizedTest
  @MethodSource(Array("mergeCubesSpaceTimeSpatialPartitionerVariants"))
  def testMergeCubeSpaceTimeSpatialPartialOverlap(variant: String, rightBeyondLeft: Boolean): Unit = {
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z")
    val denseLeft = buildSpatioTemporalDataCube(util.Arrays.asList(ByteArrayTile.fill(10.toByte, 256, 256), ByteArrayTile.fill(20.toByte, 256, 256)), dates, tilingFactor = 4)
    val instants = denseLeft.keys.map(_.instant).distinct().collect().sorted
    assertEquals(dates.size, instants.length)
    assertEquals(16, denseLeft.map(_._1.spatialKey).distinct().count()) // sanity check: dense/continuous 4x4 grid

    val (leftCubeBase, rightKeys) =
      if (rightBeyondLeft) {
        val missingLeftKey = SpaceTimeKey(0, 0, instants(1))
        val leftBounds = KeyBounds(SpaceTimeKey(0, 0, instants.head), SpaceTimeKey(1, 3, instants.last))
        (ContextRDD(denseLeft.filter { case (k, _) => k.col <= 1 && k != missingLeftKey }, denseLeft.metadata.copy(bounds = leftBounds)),
          Set(SpatialKey(0, 0), SpatialKey(1, 1), SpatialKey(2, 0), SpatialKey(3, 2)))
      } else {
        (denseLeft, Set(SpatialKey(0, 0), SpatialKey(1, 1), SpatialKey(2, 3), SpatialKey(3, 0)))
      }
    val leftKeys = leftCubeBase.keys.collect().toSet
    val leftCube = withPartitionerVariant(leftCubeBase, if (variant == "sparseWithKeysRightKeys") "sparseWithKeys" else variant)

    val fullRight: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc,
      MultibandTile(ByteArrayTile.fill(3.toByte, 256, 256), ByteArrayTile.fill(4.toByte, 256, 256)), denseLeft.metadata.tileLayout)
    val sparseRight = fullRight.withContext(_.filter { case (k, _) => rightKeys.contains(k) })
    val rightCube: MultibandTileLayerRDD[SpatialKey] =
      if (variant == "sparseWithKeysRightKeys") {
        val keys = rightKeys.toArray
        val indices = keys.map(new SparseSpatialPartitioner(Array.empty, 0).toIndex).distinct.sorted
        val partitioner = SpacePartitioner[SpatialKey](sparseRight.metadata.bounds)(implicitly, implicitly, new SparseSpatialPartitioner(indices, 0, Some(keys)))
        ContextRDD(new ShuffledRDD[SpatialKey, MultibandTile, MultibandTile](sparseRight, partitioner), sparseRight.metadata)
      } else sparseRight

    val processes = new OpenEOProcesses()
    val (merged, jobs) = jobsStartedBy(processes.mergeCubes_SpaceTime_Spatial(leftCube, rightCube, "subtract", swapOperands = false))
    assertEquals(Seq.empty, jobs, "merging should not start Spark jobs, e.g. to look up keys")

    assertShuffleBehaviour(variant, rightBeyondLeft, leftCube, merged)

    // the index class of the left cube is retained, except for a sparse index without keys, which can't be extended
    val leftIndex = leftCube.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    val mergedIndex = merged.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    if (variant == "sparseNoKeys") assertEquals(classOf[ConfigurableSpaceTimePartitioner], mergedIndex.getClass)
    else assertEquals(leftIndex.getClass, mergedIndex.getClass)

    val expectedKeys = leftKeys ++ (for (k <- rightKeys; t <- instants) yield SpaceTimeKey(k, TemporalKey(t)))
    variant match {
      // the keys of both cubes are known, so are the keys of the result
      case "sparseWithKeysRightKeys" => assertEquals(Some(expectedKeys), OpenEOProcesses.findPartitionerKeys(merged).map(_.toSet))
      // the keys of the right cube are unknown: the keys of the result are only known if all keys within the bounds of
      // the right cube are keys of the left cube
      case "sparseWithKeys" =>
        if (rightBeyondLeft) assertEquals(None, OpenEOProcesses.findPartitionerKeys(merged))
        else assertEquals(Some(expectedKeys), OpenEOProcesses.findPartitionerKeys(merged).map(_.toSet))
      case _ =>
    }

    assertKeysInOwnRegion(merged)
    val collected = merged.collect()
    assertEquals(expectedKeys.size, collected.length)
    assertEquals(expectedKeys, collected.map(_._1).toSet)
    for ((key, tile) <- collected) {
      assertEquals(2, tile.bandCount)
      val expected = (leftKeys.contains(key), rightKeys.contains(key.spatialKey)) match {
        case (true, true) => (10 - 3, 20 - 4)
        case (true, false) => (10, 20)
        case (false, true) => (3, 4)
        case _ => fail(s"unexpected key $key")
      }
      assertEquals(expected, (tile.band(0).get(0, 0), tile.band(1).get(0, 0)), s"values at $key")
    }
  }

  /**
   * The right cube has a sparse partitioner with keys in another layout (smaller tiles) than the merged cube, so it is
   * retiled. The keys of its partitioner are remapped to the merged layout, so they remain known: merging starts no
   * Spark jobs, every key is in its own partition, and for a sparse left partitioner with keys, the keys of the result
   * are exactly the keys of the merged cube.
   */
  @ParameterizedTest
  @ValueSource(strings = Array("sparseWithKeys", "configurable", "byTile"))
  def testMergeCubeSpaceTimeSpatialSparseRightOtherLayout(variant: String): Unit = {
    val dates = Seq("2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z")
    // 4x4 tiles of 64x64 pixels, the left cube only covers columns 0 and 1
    val denseLeft = buildSpatioTemporalDataCube(util.Arrays.asList(ByteArrayTile.fill(10.toByte, 256, 256), ByteArrayTile.fill(20.toByte, 256, 256)), dates, tilingFactor = 4)
    val instants = denseLeft.keys.map(_.instant).distinct().collect().sorted
    val leftBounds = KeyBounds(SpaceTimeKey(0, 0, instants.head), SpaceTimeKey(1, 3, instants.last))
    val leftCube = withPartitionerVariant(ContextRDD(denseLeft.filter(_._1.col <= 1), denseLeft.metadata.copy(bounds = leftBounds)), variant)
    val leftKeys = leftCube.keys.collect().toSet

    // 8x8 tiles of 32x32 pixels over the same extent: each right tile is the upper left quarter of a merged tile
    val fineRight: MultibandTileLayerRDD[SpatialKey] = TileLayerRDDBuilders.createMultibandTileLayerRDD(sc,
      MultibandTile(ByteArrayTile.fill(3.toByte, 256, 256), ByteArrayTile.fill(4.toByte, 256, 256)), TileLayout(8, 8, 32, 32))
    assertNotEquals(denseLeft.metadata.layout, fineRight.metadata.layout)
    val fineKeys = Array(SpatialKey(0, 0), SpatialKey(2, 2), SpatialKey(4, 0), SpatialKey(6, 4))
    val mergedRightKeys = Set(SpatialKey(0, 0), SpatialKey(1, 1), SpatialKey(2, 0), SpatialKey(3, 2))
    val sparseRight = fineRight.withContext(_.filter { case (k, _) => fineKeys.contains(k) })
    val indices = fineKeys.map(new SparseSpatialPartitioner(Array.empty, 0).toIndex).distinct.sorted
    val rightPartitioner = SpacePartitioner[SpatialKey](sparseRight.metadata.bounds)(implicitly, implicitly, new SparseSpatialPartitioner(indices, 0, Some(fineKeys)))
    val rightCube = ContextRDD(new ShuffledRDD[SpatialKey, MultibandTile, MultibandTile](sparseRight, rightPartitioner), sparseRight.metadata)

    val processes = new OpenEOProcesses()
    val (merged, jobs) = jobsStartedBy(processes.mergeCubes_SpaceTime_Spatial(leftCube, rightCube, "subtract", swapOperands = false))
    // The relayout itself runs one metadata-only job (TileRDDReproject.matchReprojectRasterExtent, a parallelize over
    // grid bounds); it never evaluates the input cubes. Any other job would mean the merge looks up keys.
    val dataJobs = jobs.filterNot(_.contains("TileRDDReproject.scala"))
    assertEquals(Seq.empty, dataJobs, "merging should not start Spark jobs on the cubes, e.g. to look up keys")
    assertEquals(denseLeft.metadata.layout, merged.metadata.layout)

    assertKeysInOwnRegion(merged)
    val collected = merged.collect()
    val collectedKeys = collected.map(_._1).toSet
    assertEquals(collected.length, collectedKeys.size)
    val expectedRightKeys = for (k <- mergedRightKeys; t <- instants) yield SpaceTimeKey(k, TemporalKey(t))
    assertTrue((leftKeys ++ expectedRightKeys).subsetOf(collectedKeys), s"missing keys: ${(leftKeys ++ expectedRightKeys) -- collectedKeys}")
    if (variant == "sparseWithKeys") {
      // the remapped keys of the right cube are the keys that resampling produces, so the keys of the result are exact
      assertEquals(Some(collectedKeys), OpenEOProcesses.findPartitionerKeys(merged).map(_.toSet))
    }

    for ((key, tile) <- collected if leftKeys.contains(key) || mergedRightKeys.contains(key.spatialKey)) {
      val expected = (leftKeys.contains(key), mergedRightKeys.contains(key.spatialKey)) match {
        case (true, true) => (10 - 3, 20 - 4)
        case (true, false) => (10, 20)
        case _ => (3, 4)
      }
      assertEquals(expected, (tile.band(0).get(0, 0), tile.band(1).get(0, 0)), s"values at $key")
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


    assertKeysInOwnRegion(merged)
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect().distinct
    assertEquals(2, mergedTimes.length)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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

    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    val firstTile: MultibandTile = merged.toJavaRDD().take(1).get(0)._2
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
    val mergedTimes: Array[TemporalKey] = merged.map((p: Tuple2[SpaceTimeKey, MultibandTile]) => p._1.temporalKey).collect()
    assertEquals(2, mergedTimes.size)
    for (item: (SpaceTimeKey, MultibandTile) <- merged.collect()) {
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
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[_]])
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
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[_]])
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
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[_]])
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
    assertTrue(merged.partitioner.get.isInstanceOf[SpacePartitioner[_]])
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

  @Test def testMergeCubesByTileShiftedMergedLayoutPreservesData(): Unit = {
    // Reproduces WorldCereal merge_cubes(S2, S1): left is a 1x1 layout (SpatialKey(0,0)) with a spatial-only
    // partitioner carrying explicit keys, right covers a wider extent at 20m so the merged 5x5 layout shifts
    // the ROI to SpatialKey(1,1). Unremapped partitioner keys previously dropped all tiles in outerJoin.
    val crs = CRS.fromEpsgCode(32631)
    val roiExtent = Extent(664200.0, 5611334.0, 664400.0, 5611534.0)
    val dates = Seq(ZonedDateTime.parse("2020-11-01T00:00:00Z"), ZonedDateTime.parse("2020-12-01T00:00:00Z"))

    val leftLayout = LayoutDefinition(Extent(663810.0, 5610650.0, 665090.0, 5611930.0), TileLayout(1, 1, 128, 128))
    val leftBounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(0, 0, dates.last))
    val leftMd = TileLayerMetadata(ShortConstantNoDataCellType, leftLayout, roiExtent, crs, leftBounds)
    val leftKeys = dates.map(d => SpaceTimeKey(0, 0, d)).toArray
    val leftEntries = leftKeys.map(k => (k, MultibandTile(ShortArrayTile.fill(100, 128, 128))))

    val rightLayout = LayoutDefinition(Extent(663800.0, 5606820.0, 668920.0, 5611940.0), TileLayout(1, 1, 256, 256))
    val rightBounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(0, 0, dates.last))
    val rightMd = TileLayerMetadata(ShortConstantNoDataCellType, rightLayout, roiExtent, crs, rightBounds)
    val rightPart = SpacePartitioner[SpaceTimeKey](rightBounds)(implicitly, implicitly, new ConfigurableSpaceTimePartitioner(7))
    val rightCube = ContextRDD(
      sc.parallelize(dates.map(d => (SpaceTimeKey(0, 0, d), MultibandTile(ShortArrayTile.fill(42, 256, 256)))))
        .partitionBy(rightPart),
      rightMd
    )

    val processes = new OpenEOProcesses()

    val byTilePart = SpacePartitioner[SpaceTimeKey](leftBounds)(
      implicitly, implicitly, new ByTileSpacetimePartitioner(Some(Array(SpatialKey(0, 0))), indexReduction = 0)
    )
    val sparseSpaceOnlyPart = SpacePartitioner[SpaceTimeKey](leftBounds)(
      implicitly, implicitly, new SparseSpaceOnlyPartitioner(Array(BigInt(0)), indexReduction = 0, Some(leftKeys))
    )

    for ((label, leftPart) <- Seq("ByTileSpacetimePartitioner" -> byTilePart, "SparseSpaceOnlyPartitioner" -> sparseSpaceOnlyPart)) {
      val leftCube = ContextRDD(sc.parallelize(leftEntries).partitionBy(leftPart), leftMd)
      val merged = processes.mergeCubes(leftCube, rightCube, operator = null)
      val tilesByKey = merged.collect().toMap

      for (date <- dates) {
        val shiftedKey = SpaceTimeKey(1, 1, date)
        assertTrue(tilesByKey.contains(shiftedKey), s"$label: expected tile at shifted key $shiftedKey, got keys ${tilesByKey.keys}")
        val tile = tilesByKey(shiftedKey)
        assertEquals(2, tile.bandCount, s"$label: expected both left and right bands")
        assertEquals(100, tile.band(0).get(64, 64), s"$label: left band value at $shiftedKey")
        assertEquals(42, tile.band(1).get(64, 64), s"$label: right band value at $shiftedKey")
      }
    }
  }

  @Test def testMergeCubesByTilePreservesIndexReduction(): Unit = {
    val idx1 = Seq(SpatialKey(3, 1), SpatialKey(7, 2))
    val idx2 = Seq(SpatialKey(3, 1), SpatialKey(6, 2), SpatialKey(1, 3))
    val sparseLayer1 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx1)
    val sparseLayer2 = LayerFixtures.aSparseSpacetimeTileLayerRdd(idx2)

    def withByTile(cube: MultibandTileLayerRDD[SpaceTimeKey], keys: Seq[SpatialKey], reduction: Int): MultibandTileLayerRDD[SpaceTimeKey] = {
      val kb = cube.metadata.bounds
      val part = SpacePartitioner[SpaceTimeKey](kb)(implicitly, implicitly, new ByTileSpacetimePartitioner(Some(keys.toArray), indexReduction = reduction))
      ContextRDD(part(cube), cube.metadata)
    }

    val merged = new OpenEOProcesses().mergeCubes(withByTile(sparseLayer1, idx1, 4), withByTile(sparseLayer2, idx2, 4), operator = null)
    val localTiles = merged.collect()
    assertEquals((idx1 ++ idx2).toSet, localTiles.map { case (key, _) => key.spatialKey }.toSet)
    merged.partitioner match {
      case Some(sp: SpacePartitioner[_]) =>
        sp.index match {
          case byTile: ByTileSpacetimePartitioner =>
            assertEquals(4, byTile.indexReduction)
            assertEquals((idx1 ++ idx2).distinct.sorted.toList, byTile.theKeys.map(_.toList).getOrElse(Nil))
          case other => fail(s"Expected ByTileSpacetimePartitioner, got $other")
        }
      case other => fail(s"Expected SpacePartitioner, got $other")
    }
  }

  @Test def testMergeCubesByTileDifferentBoundsPreservesRightKeys(): Unit = {
    val crs = CRS.fromEpsgCode(32631)
    val date = ZonedDateTime.parse("2020-11-01T00:00:00Z")
    val layout = LayoutDefinition(Extent(0.0, 0.0, 3 * 128 * 10.0, 3 * 128 * 10.0), TileLayout(3, 3, 128, 128))
    val sharedIndex = new ByTileSpacetimePartitioner(None, indexReduction = 2)

    val leftBounds = KeyBounds(SpaceTimeKey(0, 0, date), SpaceTimeKey(1, 1, date))
    val leftMd = TileLayerMetadata(ShortConstantNoDataCellType, layout, layout.extent, crs, leftBounds)
    val leftPart = SpacePartitioner[SpaceTimeKey](leftBounds)(implicitly, implicitly, sharedIndex)
    val leftCube = ContextRDD(
      sc.parallelize(Seq((SpaceTimeKey(0, 0, date), MultibandTile(ShortArrayTile.fill(10, 128, 128))))).partitionBy(leftPart),
      leftMd
    )

    val rightBounds = KeyBounds(SpaceTimeKey(0, 0, date), SpaceTimeKey(2, 2, date))
    val rightMd = TileLayerMetadata(ShortConstantNoDataCellType, layout, layout.extent, crs, rightBounds)
    val rightPart = SpacePartitioner[SpaceTimeKey](rightBounds)(implicitly, implicitly, sharedIndex)
    val rightCube = ContextRDD(
      sc.parallelize(Seq(
        (SpaceTimeKey(0, 0, date), MultibandTile(ShortArrayTile.fill(20, 128, 128))),
        (SpaceTimeKey(2, 2, date), MultibandTile(ShortArrayTile.fill(30, 128, 128)))
      )).partitionBy(rightPart),
      rightMd
    )

    val merged = new OpenEOProcesses().mergeCubes(leftCube, rightCube, operator = null)
    val tilesByKey = merged.collect().toMap
    assertEquals(Set(SpaceTimeKey(0, 0, date), SpaceTimeKey(2, 2, date)), tilesByKey.keySet)
    assertEquals(10, tilesByKey(SpaceTimeKey(0, 0, date)).band(0).get(0, 0))
    assertEquals(20, tilesByKey(SpaceTimeKey(0, 0, date)).band(1).get(0, 0))
    assertEquals(30, tilesByKey(SpaceTimeKey(2, 2, date)).band(1).get(0, 0))
  }

}
