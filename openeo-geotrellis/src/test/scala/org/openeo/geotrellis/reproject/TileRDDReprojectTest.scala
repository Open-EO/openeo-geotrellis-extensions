package org.openeo.geotrellis.reproject

import geotrellis.layer._
import geotrellis.proj4.CRS
import geotrellis.raster._
import geotrellis.raster.resample.NearestNeighbor
import geotrellis.spark._
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.util.SparkUtils
import geotrellis.vector.Extent
import org.apache.spark.{HashPartitioner, SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.openeo.geotrellis.OpenEOProcesses
import org.openeo.geotrelliscommon.{ConfigurableSpaceTimePartitioner, ConfigurableSpatialPartitioner, SparseSpaceTimePartitioner}

import java.time.ZonedDateTime

object TileRDDReprojectTest {
  private var sc: SparkContext = _

  @BeforeAll
  def setupSpark(): Unit =
    sc = SparkUtils.createLocalSparkContext("local[2]", classOf[TileRDDReprojectTest].getSimpleName, new SparkConf())

  @AfterAll
  def tearDownSpark(): Unit = sc.stop()
}

class TileRDDReprojectTest {
  import TileRDDReprojectTest._

  private val crs = CRS.fromEpsgCode(32631)
  private val tileSize = 256
  private val layoutCols = 16
  private val sourceCellSize = 20.0
  private val extent = {
    val size = layoutCols * tileSize * sourceCellSize
    Extent(500000, 5600000, 500000 + size, 5600000 + size)
  }
  private val sourceLayout = LayoutDefinition(extent, TileLayout(layoutCols, layoutCols, tileSize, tileSize))
  // 16x coarser: 20m to 320m
  private val downsampledLayout = LayoutDefinition(extent, TileLayout(1, 1, tileSize, tileSize))
  private val dates = Seq("2025-08-01T00:00:00Z", "2025-08-02T00:00:00Z", "2025-08-03T00:00:00Z").map(ZonedDateTime.parse)

  private def spaceTimeKeys: Seq[SpaceTimeKey] = for {
    date <- dates
    col <- 0 until layoutCols
    row <- 0 until layoutCols
  } yield SpaceTimeKey(col, row, date)

  private def cube(index: PartitionerIndex[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val keyBounds = KeyBounds(spaceTimeKeys.min, spaceTimeKeys.max)
    val metadata = TileLayerMetadata(ByteConstantNoDataCellType, sourceLayout, extent, crs, keyBounds)
    val partitioner = SpacePartitioner(keyBounds)(implicitly, implicitly, index)
    val dates = this.dates
    val tileSize = this.tileSize

    val tiles = sc.parallelize(spaceTimeKeys)
      .map(key => key -> MultibandTile(ByteArrayTile.fill((dates.indexOf(key.time) + 1).toByte, tileSize, tileSize)))
      .partitionBy(partitioner)

    ContextRDD(tiles, metadata)
  }

  private def assertValuesPreserved(resampled: MultibandTileLayerRDD[SpaceTimeKey]): Unit = {
    val tiles = resampled.collect()
    assertEquals(dates.map(SpaceTimeKey(0, 0, _)).toSet, tiles.map(_._1).toSet)

    for ((key, tile) <- tiles) {
      val expected = dates.indexOf(key.time) + 1
      assertEquals((expected, expected), tile.band(0).findMinMax)
    }
  }

  @Test
  def downsamplingReducesSourceBoundsSpacePartitioner(): Unit = {
    val input = cube(new ConfigurableSpaceTimePartitioner(indexReduction = 0))
    val inputNumPartitions = input.getNumPartitions

    val (_, resampled) = new OpenEOProcesses().resampleCubeSpatial_spacetime(input, crs, downsampledLayout, NearestNeighbor, null)

    assertTrue(resampled.partitioner.get.isInstanceOf[SpacePartitioner[_]])
    assertTrue(resampled.getNumPartitions * 10 < inputNumPartitions,
      s"expected far fewer than $inputNumPartitions partitions but got ${resampled.getNumPartitions}")
    assertValuesPreserved(resampled)
  }

  @Test
  def downsamplingRetargetsSparseSpaceTimePartitioner(): Unit = {
    val keys = spaceTimeKeys.toArray
    val indices = keys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
    val input = cube(new SparseSpaceTimePartitioner(indices, 0, Some(keys)))

    val (_, resampled) = TileRDDReproject(input, crs, Right(downsampledLayout), 16, NearestNeighbor, None)

    val index = resampled.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    assertTrue(index.isInstanceOf[SparseSpaceTimePartitioner])
    assertEquals(dates.map(SpaceTimeKey(0, 0, _)).toSet, index.asInstanceOf[SparseSpaceTimePartitioner].theKeys.get.toSet)
    assertEquals(dates.size, resampled.getNumPartitions)
    assertValuesPreserved(resampled)
  }

  @Test
  def partitionerIsKeptWithoutSignificantDownsampling(): Unit = {
    val input = cube(new ConfigurableSpaceTimePartitioner(indexReduction = 0))
    val partitioner = input.partitioner

    // same resolution, other tile size
    val retiledLayout = LayoutDefinition(extent, TileLayout(layoutCols * 2, layoutCols * 2, tileSize / 2, tileSize / 2))
    val (_, resampled) = TileRDDReproject(input, crs, Right(retiledLayout), 0, NearestNeighbor, partitioner)

    assertEquals(partitioner, resampled.partitioner)
  }

  @Test
  def downsamplingWithoutSpacePartitionerFallsBackToHashPartitioner(): Unit = {
    val adapted = TileRDDReproject.adaptPartitionerToDownsampling[SpaceTimeKey](
      partitioner = None, sourceNumPartitions = 1000, tileCountRatio = 1.0 / 256, targetBounds = EmptyBounds)

    assertEquals(Some(new HashPartitioner(4)), adapted)
  }

  @Test
  def sparseTargetLayoutPartitionerIsNotChangedByDownsampling(): Unit = {
    val keys = spaceTimeKeys.toArray
    val indices = keys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
    val sparse = SpacePartitioner(KeyBounds(keys.min, keys.max))(implicitly, implicitly, new SparseSpaceTimePartitioner(indices, 0, Some(keys)))

    val adapted = TileRDDReproject.adaptPartitionerToDownsampling[SpaceTimeKey](
      Some(sparse), sourceNumPartitions = 1000, tileCountRatio = 1.0 / 256, targetBounds = KeyBounds(keys.min, keys.max))

    assertEquals(Some(sparse), adapted)
  }

  @Test
  def upsamplingIncreasesIndexReductionToKeepPartitionCountInCheck(): Unit = {
    assertEquals(0, TileRDDReproject.indexReductionIncrease(0.25))
    assertEquals(0, TileRDDReproject.indexReductionIncrease(1.0))
    assertEquals(10, TileRDDReproject.indexReductionIncrease(1024.0))
    assertEquals(0, TileRDDReproject.indexReductionIncrease(Double.NaN))

    val keys = spaceTimeKeys.toArray
    val bounds = KeyBounds(keys.min, keys.max)
    val source = SpacePartitioner(bounds)(implicitly, implicitly, new ConfigurableSpaceTimePartitioner(indexReduction = 2))
    val converted = TileRDDReproject.partitionerToTargetLayout[SpaceTimeKey](source, k => Seq(k), bounds, indexReductionIncrease = 6)

    val index = converted.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.asInstanceOf[ConfigurableSpaceTimePartitioner]
    assertEquals(8, index.indexReduction)
  }

  /**
   * ConfigurableSpatialPartitioner shifts each axis (Z2(col >> r, row >> r)) instead of the Z value, so a region covers
   * 4^r tiles instead of 2^r: upsampling must increase its reduction by half the bits of the tile count ratio.
   */
  @Test
  def upsamplingKeepsPartitionCountOfConfigurableSpatialPartitioner(): Unit = {
    val source = SpacePartitioner(KeyBounds(SpatialKey(0, 0), SpatialKey(63, 63)))(implicitly, implicitly, new ConfigurableSpatialPartitioner(indexReduction = 4))
    // 4x finer in both directions: 16x more tiles
    val remap: SpatialKey => Iterable[SpatialKey] = key => for (dc <- 0 until 4; dr <- 0 until 4) yield SpatialKey(key.col * 4 + dc, key.row * 4 + dr)
    val targetBounds = KeyBounds(SpatialKey(0, 0), SpatialKey(255, 255))

    val converted = TileRDDReproject.partitionerToTargetLayout[SpatialKey](source, remap, targetBounds, TileRDDReproject.indexReductionIncrease(16.0))

    assertEquals(16, source.numPartitions)
    assertEquals(source.numPartitions, converted.numPartitions)
  }

  @Test
  def negativeTargetKeysAreDroppedFromPartitionerKeys(): Unit = {
    val keys = spaceTimeKeys.toArray
    val bounds = KeyBounds(keys.min, keys.max)
    val indices = keys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
    val source = SpacePartitioner(bounds)(implicitly, implicitly, new SparseSpaceTimePartitioner(indices, 0, Some(keys)))
    // one column to the left: the keys of column 0 get a negative column
    val shiftLeft: SpatialKey => Iterable[SpatialKey] = key => Seq(SpatialKey(key.col - 1, key.row))

    val converted = TileRDDReproject.partitionerToTargetLayout[SpaceTimeKey](source, shiftLeft, bounds)

    val targetKeys = converted.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.asInstanceOf[SparseSpaceTimePartitioner].theKeys.get
    assertEquals(keys.filter(_.col > 0).map(key => key.copy(col = key.col - 1)).toSet, targetKeys.toSet)
  }

  @Test
  def sourcePartitionerIsConvertedToTargetLayoutWithoutDownsampling(): Unit = {
    val keys = spaceTimeKeys.toArray
    val indices = keys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted
    val input = cube(new SparseSpaceTimePartitioner(indices, 0, Some(keys)))

    // same resolution, tiles half the size: every source key becomes 2x2 target keys
    val retiledLayout = LayoutDefinition(extent, TileLayout(layoutCols * 2, layoutCols * 2, tileSize / 2, tileSize / 2))
    val (_, retiled) = TileRDDReproject(input, crs, Right(retiledLayout), 0, NearestNeighbor, None)

    val partitioner = retiled.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
    val targetKeys = partitioner.index.asInstanceOf[SparseSpaceTimePartitioner].theKeys.get
    val expectedKeys = for (date <- dates; col <- 0 until layoutCols * 2; row <- 0 until layoutCols * 2) yield SpaceTimeKey(col, row, date)
    assertEquals(expectedKeys.toSet, targetKeys.toSet)
    assertEquals(retiled.metadata.bounds, partitioner.bounds)
    assertEquals(expectedKeys.toSet, retiled.keys.collect().toSet)
  }

  @Test
  def explicitTargetLayoutPartitionerIsNotRemapped(): Unit = {
    val input = cube(new ConfigurableSpaceTimePartitioner(indexReduction = 0))
    val retiledLayout = LayoutDefinition(extent, TileLayout(layoutCols * 2, layoutCols * 2, tileSize / 2, tileSize / 2))

    val targetKeys = for (date <- dates; col <- 0 until layoutCols * 2; row <- 0 until layoutCols * 2) yield SpaceTimeKey(col, row, date)
    val targetBounds = KeyBounds(targetKeys.min, targetKeys.max)
    val indices = targetKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 0)).distinct.sorted.toArray
    val explicit = SpacePartitioner(targetBounds)(implicitly, implicitly, new SparseSpaceTimePartitioner(indices, 0, Some(targetKeys.toArray)))

    val (_, retiled) = TileRDDReproject(input, crs, Right(retiledLayout), 0, NearestNeighbor, Some(explicit))

    val index = retiled.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index.asInstanceOf[SparseSpaceTimePartitioner]
    assertEquals(targetKeys.toSet, index.theKeys.get.toSet)
  }

  @Test
  def adaptPartitionerToDownsamplingClampsNegativeSpatialBounds(): Unit = {
    val index = new ConfigurableSpaceTimePartitioner(indexReduction = 0)
    val largeBounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(15, 15, dates.last))
    val sourcePartitioner = SpacePartitioner(largeBounds)(implicitly, implicitly, index)

    // Reprojected extent overshoots the target layout origin, producing row = -1 in targetBounds
    val negativeMinBounds = KeyBounds(SpaceTimeKey(0, -1, dates.head), SpaceTimeKey(2, 2, dates.last))
    val adapted = TileRDDReproject.adaptPartitionerToDownsampling[SpaceTimeKey](
      Some(sourcePartitioner), sourceNumPartitions = sourcePartitioner.numPartitions, tileCountRatio = 0.25, targetBounds = negativeMinBounds)

    val adaptedSp = adapted.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
    assertEquals(KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(2, 2, dates.last)), adaptedSp.bounds)
    assertTrue(adaptedSp.numPartitions > 0 && adaptedSp.numPartitions * 2 <= sourcePartitioner.numPartitions)

    // All-negative bounds: cannot build a valid non-empty Z-order partitioner, so keep the input partitioner
    val allNegativeBounds = KeyBounds(SpaceTimeKey(-3, -3, dates.head), SpaceTimeKey(-1, -1, dates.last))
    val kept = TileRDDReproject.adaptPartitionerToDownsampling[SpaceTimeKey](
      Some(sourcePartitioner), sourceNumPartitions = sourcePartitioner.numPartitions, tileCountRatio = 0.25, targetBounds = allNegativeBounds)
    assertEquals(Some(sourcePartitioner), kept)
  }

  @Test
  def partitionerToTargetLayoutClampsNegativeSpatialBounds(): Unit = {
    val index = new ConfigurableSpaceTimePartitioner(indexReduction = 2)
    val sourceBounds = KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(15, 15, dates.last))
    val sourcePartitioner = SpacePartitioner(sourceBounds)(implicitly, implicitly, index)
    val shiftUpLeft: SpatialKey => Iterable[SpatialKey] = key => Seq(SpatialKey(key.col - 1, key.row - 1))

    val shiftedBounds = KeyBounds(SpaceTimeKey(-1, -1, dates.head), SpaceTimeKey(14, 14, dates.last))
    val converted = TileRDDReproject.partitionerToTargetLayout[SpaceTimeKey](sourcePartitioner, shiftUpLeft, shiftedBounds)
    val convertedSp = converted.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
    assertEquals(KeyBounds(SpaceTimeKey(0, 0, dates.head), SpaceTimeKey(14, 14, dates.last)), convertedSp.bounds)
    assertTrue(convertedSp.numPartitions > 0)

    val allNegativeBounds = KeyBounds(SpaceTimeKey(-5, -5, dates.head), SpaceTimeKey(-1, -1, dates.last))
    val kept = TileRDDReproject.partitionerToTargetLayout[SpaceTimeKey](sourcePartitioner, shiftUpLeft, allNegativeBounds)
    assertEquals(sourcePartitioner, kept)
  }

  @Test
  def resampleCubeSpatialHandlesNegativeTargetBoundsAcrossUtmZones(): Unit = {
    // Reproduces cross-UTM resample (EPSG:32631 128x128 tiles -> EPSG:32632 256x256 tiles) where the
    // reprojected source extent slightly exceeds target layout ymax (row = -1) while tileCountRatio < 0.5
    // triggers adaptPartitionerToDownsampling, and also exercises partitionerToTargetLayout (partitioner = null).
    val srcCrs = CRS.fromEpsgCode(32631)
    val dstCrs = CRS.fromEpsgCode(32632)
    val srcLayout = LayoutDefinition(Extent(726480.0, 5445670.0, 752080.0, 5471270.0), TileLayout(20, 20, 128, 128))
    val srcExtent = Extent(727491.13, 5448663.52, 749410.30, 5470389.09)
    val dstLayout = LayoutDefinition(Extent(289810.0, 5444000.0, 315410.0, 5469600.0), TileLayout(10, 10, 256, 256))
    val dstExtent = Extent(291304.73, 5447516.26, 312036.38, 5468286.93)

    val srcDates = Seq("2025-08-01T00:00:00Z", "2025-08-02T00:00:00Z").map(ZonedDateTime.parse)
    val srcKeys = for (d <- srcDates; col <- 0 until 4; row <- 0 until 4) yield SpaceTimeKey(col, row, d)
    val srcBounds = KeyBounds(SpaceTimeKey(0, 0, srcDates.head), SpaceTimeKey(17, 17, srcDates.last))
    val srcMetadata = TileLayerMetadata(ByteConstantNoDataCellType, srcLayout, srcExtent, srcCrs, srcBounds)
    val srcPartitioner = SpacePartitioner(srcBounds)(implicitly, implicitly, new ConfigurableSpaceTimePartitioner(indexReduction = 4))
    val srcRdd = ContextRDD(
      sc.parallelize(srcKeys)
        .map(k => k -> MultibandTile(ByteArrayTile.fill(7.toByte, 128, 128)))
        .partitionBy(srcPartitioner),
      srcMetadata
    )

    // Give target cube a denser partitioner than source so currentNumPartitions > 2 * proposedNumPartitions
    // and adaptPartitionerToDownsampling rebuilds SpacePartitioner on targetBounds (which has row = -1).
    val dstBounds = KeyBounds(SpaceTimeKey(0, 0, srcDates.head), SpaceTimeKey(8, 8, srcDates.last))
    val dstMetadata = TileLayerMetadata(ByteConstantNoDataCellType, dstLayout, dstExtent, dstCrs, dstBounds)
    val dstPartitioner = SpacePartitioner(dstBounds)(implicitly, implicitly, new ConfigurableSpaceTimePartitioner(indexReduction = 0))
    assertTrue(dstPartitioner.numPartitions > 2 * math.ceil(srcPartitioner.numPartitions * 0.25).toInt)
    val dstRdd = ContextRDD(
      sc.parallelize(Seq(SpaceTimeKey(0, 0, srcDates.head) -> MultibandTile(ByteArrayTile.fill(1.toByte, 256, 256))))
        .partitionBy(dstPartitioner),
      dstMetadata
    )

    val processes = new OpenEOProcesses()
    val (_, resampledWithTarget) = processes.resampleCubeSpatial(srcRdd, dstRdd, NearestNeighbor)
    val (_, resampledWithoutTarget) = processes.resampleCubeSpatial_spacetime(srcRdd, dstCrs, dstLayout, NearestNeighbor, null)

    for (resampled <- Seq(resampledWithTarget, resampledWithoutTarget)) {
      val minSpatial = resampled.metadata.bounds.get.minKey.spatialKey
      assertTrue(minSpatial.col >= 0 && minSpatial.row >= 0, s"Expected non-negative bounds, got ${resampled.metadata.bounds}")
      val sp = resampled.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
      assertTrue(sp.bounds.get.minKey.col >= 0 && sp.bounds.get.minKey.row >= 0)
      val collected = resampled.collect()
      assertTrue(collected.nonEmpty)
      assertTrue(collected.forall { case (k, _) => k.col >= 0 && k.row >= 0 })
      assertTrue(collected.exists { case (_, tile) => tile.band(0).findMinMax._2 == 7 })
    }
  }
}
