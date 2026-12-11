package org.openeo.geotrellis.sharding

import geotrellis.layer.{KeyBounds, LayoutDefinition, SpatialKey, TileLayerMetadata}
import geotrellis.proj4.CRS
import geotrellis.raster.{FloatConstantNoDataCellType, GridBounds, TileLayout}
import geotrellis.vector.Extent
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Test

import scala.jdk.CollectionConverters._

class ShardPlannerTest {

  /** 5x5 tiles of 64 pixels of 2 meter */
  private val metadata = TileLayerMetadata(
    FloatConstantNoDataCellType,
    LayoutDefinition(Extent(0, 0, 640, 640), TileLayout(5, 5, 64, 64)),
    Extent(0, 0, 640, 640),
    CRS.fromEpsgCode(32631),
    KeyBounds(SpatialKey(0, 0), SpatialKey(4, 4))
  )

  @Test
  def testPlanShards(): Unit = {
    val plan = ShardPlanner.planShards(metadata, null, 128)
    assertTrue(plan.aligned)
    assertEquals(32631, plan.epsg)
    assertEquals(320, plan.rows)
    assertEquals(320, plan.cols)
    assertEquals(9, plan.shardCount)
    assertEquals(Extent(0, 0, 640, 640), plan.outputExtent)

    val shards = plan.shards.asScala
    assertEquals((0 until 9).toList, shards.map(_.index).toList)
    assertEquals(GridBounds(0, 0, 1, 1), shards.head.tileBounds)
    assertEquals(Extent(0, 384, 256, 640), shards.head.extent)
    // border shards only have the remaining tile
    assertEquals(GridBounds(4, 4, 4, 4), shards.last.tileBounds)
    assertEquals(Extent(512, 0, 640, 128), shards.last.extent)
    // all tiles belong to exactly one shard
    val tiles = shards.flatMap(s => for (c <- s.tileBounds.colMin to s.tileBounds.colMax; r <- s.tileBounds.rowMin to s.tileBounds.rowMax) yield (c, r))
    assertEquals(25, tiles.distinct.size)
    assertEquals(25, tiles.size)
  }

  @Test
  def testShardSizeHasToBeAMultipleOfTheTileSize(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => ShardPlanner.planShards(metadata, null, 100))
    assertThrows(classOf[IllegalArgumentException], () => ShardPlanner.planShards(metadata, null, 0))
  }

  @Test
  def testCropBoundsOnTheTileGrid(): Unit = {
    val plan = ShardPlanner.planShards(metadata, Extent(128, 0, 640, 512), 128)
    assertTrue(plan.aligned)
    assertEquals(Extent(128, 0, 640, 512), plan.outputExtent)
    assertEquals(256, plan.rows)
    assertEquals(256, plan.cols)
    assertEquals(4, plan.shardCount)
    // the layout starts one tile before and one tile above the output
    assertEquals(Some((-1, -1)), plan.tileOffset(metadata.layout))
  }

  @Test
  def testCropBoundsOffTheTileGrid(): Unit = {
    val plan = ShardPlanner.planShards(metadata, Extent(100, 0, 640, 640), 128)
    assertFalse(plan.aligned)
    assertEquals(None, plan.tileOffset(metadata.layout))
  }

  @Test
  def testCrsWithoutEpsgCode(): Unit = {
    val crs = CRS.fromString("+proj=laea +lat_0=10 +lon_0=17 +x_0=1234 +y_0=0 +ellps=GRS80 +units=m +no_defs")
    val plan = ShardPlanner.planShards(metadata.copy(crs = crs), null, 128)
    assertEquals(crs, plan.crs)
    assertEquals(-1, plan.epsg)
  }

  @Test
  def testTileOffset(): Unit = {
    val outputExtent = Extent(0, 0, 640, 640)
    val shardLayout = LayoutDefinition(Extent(256, 128, 512, 384), TileLayout(2, 2, 64, 64))
    assertEquals(Some((2, 2)), ShardPlanner.tileOffset(shardLayout, outputExtent))
    val shifted = shardLayout.copy(extent = shardLayout.extent.translate(10.0, 0.0))
    assertEquals(None, ShardPlanner.tileOffset(shifted, outputExtent))
  }
}
