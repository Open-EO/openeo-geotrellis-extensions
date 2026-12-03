package org.openeo.geotrellis.sharding

import geotrellis.layer.LayoutDefinition
import geotrellis.raster.GridBounds
import geotrellis.vector.Extent

/**
 * One independently computed part of a larger output.
 *
 * @param index      position of this shard in the plan
 * @param tileBounds tiles (column/row index in the output grid, both ends inclusive) that this shard covers
 * @param extent     area covered by those tiles, clipped to the output extent, in the CRS of the output
 */
class ShardInfo(val index: Int, val tileBounds: GridBounds[Int], val extent: Extent) extends Serializable {
  def xmin: Double = extent.xmin
  def ymin: Double = extent.ymin
  def xmax: Double = extent.xmax
  def ymax: Double = extent.ymax

  override def toString = s"ShardInfo($index, $tileBounds, $extent)"
}

/**
 * Division of the output grid of a single save into shards that are computed and written independently
 * (see [[ShardPlanner.planShards]]). The grid of the output is the one that a single, unsharded save would produce:
 * its tiles start at the upper left corner of the output extent.
 *
 * @param outputExtent extent of the complete output
 * @param rows         number of pixel rows of the complete output
 * @param cols         number of pixel columns of the complete output
 * @param tileRows     tile height in pixels
 * @param tileCols     tile width in pixels
 * @param epsg         EPSG code of the output, or -1 if it has none
 * @param aligned      whether the tiles of the layout used for planning are on the tile grid of the output
 */
class ShardPlan(val outputExtent: Extent,
                val rows: Int,
                val cols: Int,
                val tileRows: Int,
                val tileCols: Int,
                val cellWidth: Double,
                val cellHeight: Double,
                val epsg: Int,
                val aligned: Boolean,
                val shards: java.util.List[ShardInfo]) extends Serializable {
  def shardCount: Int = shards.size()

  /** See [[ShardPlanner.tileOffset]]. */
  def tileOffset(layout: LayoutDefinition): Option[(Int, Int)] = ShardPlanner.tileOffset(layout, outputExtent)

  override def toString = s"ShardPlan($outputExtent, ${rows}x$cols pixels, ${tileRows}x$tileCols pixel tiles, ${shards.size()} shards)"
}
