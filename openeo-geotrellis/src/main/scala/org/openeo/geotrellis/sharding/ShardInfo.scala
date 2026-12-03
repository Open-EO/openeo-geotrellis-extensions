package org.openeo.geotrellis.sharding

import geotrellis.raster.GridBounds
import geotrellis.vector.Extent

/**
 * One independently computed part of a larger output.
 *
 * @param index      identifies the shard: its 0-based position in [[ShardPlan.shards]], row-major from the upper left.
 *                   It does not determine what the shard computes or where it is written (`tileBounds` and `extent` do).
 *                   It names the shard in logs, error messages and Spark accumulators, and in the driver in the Spark
 *                   job group of the shard, through which the shard is cancelled when another one fails; so it has to
 *                   be unique within a plan.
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
