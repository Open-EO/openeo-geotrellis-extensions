package org.openeo.geotrellis.sharding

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
