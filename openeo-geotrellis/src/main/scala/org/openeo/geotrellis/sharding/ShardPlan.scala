package org.openeo.geotrellis.sharding

import geotrellis.layer.LayoutDefinition
import geotrellis.proj4.CRS
import geotrellis.vector.Extent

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
 * @param crs          CRS of the output
 * @param aligned      whether the pixel grid of the planned layer's layout coincides with that of the output: the
 *                     upper left corner of the layout is a whole number of pixels away from that of the output (see
 *                     [[ShardPlanner.pixelOffset]]). Shards can then place their pixels directly into their output
 *                     shard blocks without resampling/retiling. It is false only on sub-pixel misalignment.
 */
class ShardPlan(val outputExtent: Extent,
                val rows: Int,
                val cols: Int,
                val tileRows: Int,
                val tileCols: Int,
                val crs: CRS,
                val aligned: Boolean,
                val shards: java.util.List[ShardInfo],
                val shardRows: Int,
                val shardCols: Int) extends Serializable {

  def this(outputExtent: Extent, rows: Int, cols: Int, tileRows: Int, tileCols: Int,
           crs: CRS, aligned: Boolean, shards: java.util.List[ShardInfo]) =
    this(outputExtent, rows, cols, tileRows, tileCols, crs, aligned, shards,
      if (shards.isEmpty) rows else shards.get(0).tileBounds.height * tileRows,
      if (shards.isEmpty) cols else shards.get(0).tileBounds.width * tileCols)

  def shardCount: Int = shards.size()

  /** Number of tile columns in the output grid. */
  def tileGridCols: Int = (cols + tileCols - 1) / tileCols

  /** Number of tile rows in the output grid. */
  def tileGridRows: Int = (rows + tileRows - 1) / tileRows

  /** EPSG code of the output, or -1 if its CRS has none. */
  def epsg: Int = crs.epsgCode.getOrElse(-1)

  /** See [[ShardPlanner.tileOffset]]. */
  def tileOffset(layout: LayoutDefinition): Option[(Int, Int)] = ShardPlanner.tileOffset(layout, outputExtent)

  /** See [[ShardPlanner.pixelOffset]]; returns None if the layout's cell size does not match this plan. */
  def pixelOffset(layout: LayoutDefinition): Option[(Int, Int)] = {
    val expectedCellWidth = outputExtent.width / cols
    val expectedCellHeight = outputExtent.height / rows
    val cellTolerance = 1e-6
    if (math.abs(layout.cellSize.width - expectedCellWidth) <= expectedCellWidth * cellTolerance &&
      math.abs(layout.cellSize.height - expectedCellHeight) <= expectedCellHeight * cellTolerance) {
      ShardPlanner.pixelOffset(layout, outputExtent)
    } else {
      None
    }
  }

  override def toString = s"ShardPlan($outputExtent, ${rows}x$cols pixels, ${tileRows}x$tileCols pixel tiles, ${shardRows}x$shardCols pixel shards, ${shards.size()} shards)"
}
