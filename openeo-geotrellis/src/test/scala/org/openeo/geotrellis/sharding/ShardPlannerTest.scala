package org.openeo.geotrellis.sharding

import geotrellis.proj4.CRS
import geotrellis.raster.GridBounds
import geotrellis.vector.Extent
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.openeo.geotrellis.{LayerFixtures, PixelType}

import java.time.ZonedDateTime
import scala.jdk.CollectionConverters._

object ShardPlannerTest {
  private var sc: SparkContext = _

  @BeforeAll
  def setupSpark(): Unit = {
    sc = SparkContext.getOrCreate(new SparkConf().setMaster("local[1]").setAppName(getClass.getName)
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer"))
  }

  @AfterAll
  def tearDownSpark(): Unit = sc.stop()
}

class ShardPlannerTest {

  // 5x5 tiles of 64 pixels
  private def layer() = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(0, 0, 640, 640), CRS.fromEpsgCode(32631),
    dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"))), cols = 320, rows = 320)

  @Test
  def testPlan(): Unit = {
    val plan = ShardPlanner.plan(layer().metadata, null, 128)
    assertTrue(plan.aligned)
    assertEquals(32631, plan.epsg)
    assertEquals(320, plan.grid.rows)
    assertEquals(320, plan.grid.cols)
    assertEquals(128, plan.shardSizePixels)
    assertEquals(9, plan.shardCount)
    assertEquals(Extent(0, 0, 640, 640), plan.outputExtent)

    val shards = plan.shards.asScala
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
  def testShardSizeIsRoundedUpToWholeTiles(): Unit = {
    val plan = ShardPlanner.plan(layer().metadata, null, 100)
    assertEquals(128, plan.shardSizePixels)
    assertEquals(9, plan.shardCount)
  }

  @Test
  def testShardSizeIsRoundedUpToTheGridRequirement(): Unit = {
    // whole tiles of 64 and whole units of 96 pixels: 192
    val plan = ShardPlanner.plan(layer().metadata, null, 128, 96)
    assertEquals(192, plan.shardSizePixels)
    assertEquals(GridBounds(0, 0, 2, 2), plan.shards.get(0).tileBounds)
    assertEquals(4, plan.shardCount)
  }

  @Test
  def testCropBounds(): Unit = {
    val plan = ShardPlanner.plan(layer().metadata, Extent(128, 0, 640, 512), 128)
    assertEquals(Extent(128, 0, 640, 512), plan.outputExtent)
    assertEquals(4, plan.shardCount)
    // the layout starts at 0, so its tiles are on the grid that starts at 128
    assertTrue(plan.aligned)
    // a crop that does not start at a tile boundary
    assertFalse(ShardPlanner.plan(layer().metadata, Extent(100, 0, 640, 512), 128).aligned)
  }

  @Test
  def testInvalidSizes(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => ShardPlanner.plan(layer().metadata, null, 0))
    assertThrows(classOf[IllegalArgumentException], () => ShardPlanner.plan(layer().metadata, null, 128, 0))
  }
}
