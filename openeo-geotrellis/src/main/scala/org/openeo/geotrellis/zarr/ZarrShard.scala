package org.openeo.geotrellis.zarr

import geotrellis.raster.GridBounds
import geotrellis.vector.Extent

/**
 * One independently computed part of a larger Zarr output.
 *
 * @param index       position of this shard in the plan
 * @param chunkBounds chunks (column/row index in the output grid, both ends inclusive) that this shard writes
 * @param extent      area covered by those chunks, clipped to the output extent, in the CRS of the output
 */
class ShardInfo(val index: Int, val chunkBounds: GridBounds[Int], val extent: Extent) extends Serializable {
  def xmin: Double = extent.xmin
  def ymin: Double = extent.ymin
  def xmax: Double = extent.xmax
  def ymax: Double = extent.ymax

  override def toString = s"ShardInfo($index, $chunkBounds, $extent)"
}

/**
 * Division of one Zarr output grid into shards that are computed and written independently.
 * The grid of the output is the one that a single, unsharded save would produce.
 *
 * @param outputExtent extent of the complete output
 * @param rows         number of pixel rows of the complete output
 * @param cols         number of pixel columns of the complete output
 * @param tileRows     chunk height in pixels
 * @param tileCols     chunk width in pixels
 * @param epsg         EPSG code of the output, or -1 if it has none
 * @param aligned      whether the tiles of the layout used for planning are on the chunk grid of the output extent
 */
class ZarrShardPlan(val outputExtent: Extent,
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

  override def toString = s"ZarrShardPlan($outputExtent, ${rows}x$cols pixels, ${tileRows}x$tileCols chunks, ${shards.size()} shards)"
}

/**
 * What a shard that initialised the Zarr store leaves behind for the shards that follow it.
 * Shards that do not initialise the store are validated against it.
 */
class ZarrShardResult(val zarrType: String,
                      val fillValue: String,
                      val bandNames: Array[String],
                      val hasTimeDimension: Boolean,
                      val timeAxis: Array[Long],
                      val metadataWritten: Boolean,
                      val chunksWritten: Long,
                      private[zarr] val metadataContent: java.util.HashMap[String, Object]) {
  def isEmpty: Boolean = chunksWritten == 0

  private[zarr] def timeIndex: Map[Long, Int] = timeAxis.zipWithIndex.toMap

  override def toString = s"ZarrShardResult($zarrType, ${timeAxis.length} instants, $chunksWritten chunks, metadataWritten=$metadataWritten)"
}
