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
 * @param aligned      whether the tile edges of the planned layer's layout coincide with those of the output grid: the
 *                     upper left corner of the layout is a whole number of tiles away from that of the output (see
 *                     [[ShardPlanner.tileOffset]]). Only then can each tile of a shard be written as exactly one tile of
 *                     the output, without retiling. It is false if the output is cropped (e.g. by `filter_bbox`) at a
 *                     pixel that is not on a tile edge of the layout; such an output can not be computed shard by shard.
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

  override def toString = s"ShardPlan($outputExtent, ${rows}x$cols pixels, ${tileRows}x$tileCols pixel tiles, ${shardRows}x$shardCols pixel shards, ${shards.size()} shards)"
}
