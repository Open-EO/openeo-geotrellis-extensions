package org.openeo.geotrellis.sharding

import geotrellis.layer.TileLayerMetadata
import geotrellis.raster.GridBounds
import geotrellis.vector.Extent
import org.openeo.geotrellis.OutputGrid
import org.slf4j.LoggerFactory

import scala.annotation.tailrec

/**
 * One independently computed part of an output.
 *
 * @param index      position of this shard in the plan
 * @param tileBounds tiles (column/row in the output grid, both ends inclusive) of this shard
 * @param extent     area covered by those tiles, clipped to the output extent, in the CRS of the output
 */
class Shard(val index: Int, val tileBounds: GridBounds[Int], val extent: Extent) extends Serializable {
  def xmin: Double = extent.xmin
  def ymin: Double = extent.ymin
  def xmax: Double = extent.xmax
  def ymax: Double = extent.ymax

  override def toString = s"Shard($index, $tileBounds, $extent)"
}

/**
 * Division of an output grid in shards that are computed independently.
 *
 * @param shardSizePixels the width and height of a shard, after rounding (see [[ShardPlanner.plan]])
 * @param aligned         whether the tiles of the layout that was planned with are on the output grid
 */
class ShardPlan(val grid: OutputGrid,
                val shardSizePixels: Int,
                val aligned: Boolean,
                val shards: java.util.List[Shard]) extends Serializable {
  def shardCount: Int = shards.size()

  def epsg: Int = grid.epsg

  def outputExtent: Extent = grid.extent

  override def toString = s"ShardPlan($grid, $shardSizePixels pixel shards, $shardCount shards)"
}

object ShardPlanner {

  private val logger = LoggerFactory.getLogger(ShardPlanner.getClass)

  def plan(metadata: TileLayerMetadata[_], cropBounds: Extent, shardSizePixels: Int): ShardPlan =
    plan(metadata, cropBounds, shardSizePixels, 1)

  /**
   * Divides the output grid of a single save of a layer with this metadata (see [[OutputGrid.of]]) in square shards.
   *
   * Shards consist of whole tiles, and of whole units of `gridRequirementPixels`, which is what a writer needs to
   * write shards independently (e.g. a storage block that holds several tiles). So `shardSizePixels` is rounded up to a
   * multiple of the tile size and of `gridRequirementPixels`. Shards at the border of the output are smaller.
   *
   * @param cropBounds the extent that is saved, in the CRS of the layer; null for the extent of the layer
   */
  def plan(metadata: TileLayerMetadata[_], cropBounds: Extent, shardSizePixels: Int, gridRequirementPixels: Int): ShardPlan = {
    if (shardSizePixels <= 0) throw new IllegalArgumentException(s"the shard size $shardSizePixels is not positive")
    if (gridRequirementPixels <= 0) throw new IllegalArgumentException(s"the grid requirement $gridRequirementPixels is not positive")

    val grid = OutputGrid.of(metadata, cropBounds)
    val unit = lcm(lcm(grid.tileCols, grid.tileRows), gridRequirementPixels)
    val size = ((shardSizePixels + unit - 1) / unit) * unit
    if (size != shardSizePixels) {
      logger.info(s"Rounded the shard size $shardSizePixels up to $size, a multiple of the ${grid.tileCols}x${grid.tileRows} tiles and of $gridRequirementPixels pixels")
    }
    val shardCols = size / grid.tileCols
    val shardRows = size / grid.tileRows

    val shards = new java.util.ArrayList[Shard]()
    for (rowMin <- 0 until grid.tileGridRows by shardRows; colMin <- 0 until grid.tileGridCols by shardCols) {
      val tileBounds = GridBounds(colMin, rowMin, math.min(colMin + shardCols, grid.tileGridCols) - 1, math.min(rowMin + shardRows, grid.tileGridRows) - 1)
      shards.add(new Shard(shards.size(), tileBounds, grid.extentOf(tileBounds)))
    }
    new ShardPlan(grid, size, grid.tileOffset(metadata.layout).isDefined, shards)
  }

  @tailrec
  private def gcd(a: Int, b: Int): Int = if (b == 0) a else gcd(b, a % b)

  private def lcm(a: Int, b: Int): Int = a / gcd(a, b) * b
}
