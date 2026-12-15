package org.openeo.geotrellis.zarr

import geotrellis.layer.{SpaceTimeKey, TileLayerMetadata}
import geotrellis.raster.CellType
import geotrellis.vector.ProjectedExtent
import org.openeo.geotrellis.sharding.{ShardPlan, ShardResult}

/**
 * Driver-side context retained when a sharded temporal Zarr store is initialised in staged mode (global time axis
 * unknown up front), so [[ZarrWriter.finalizeZarr]] can write the final metadata and move staged instant directories
 * into their sorted time indices.
 */
private[zarr] case class StagedZarrContext(plan: ShardPlan,
                                           metadata: TileLayerMetadata[SpaceTimeKey],
                                           zarrOptions: ZarrOptions)

/**
 * The [[ShardResult]] of writing one shard of a Zarr output with [[ZarrWriter.saveZarrShard]] or
 * [[ZarrWriter.saveZarrShardSpatial]], or of initialising the store with [[ZarrWriter.initZarr]] /
 * [[ZarrWriter.initZarrSpatial]].
 *
 * The store can be initialised either up front via [[ZarrWriter.initZarr]] (direct mode when the global time axis is
 * known, or staged mode when it is assembled across shards at [[ZarrWriter.finalizeZarr]]) or lazily by the first
 * non-empty shard. The initialising result is set as reference of the shards with [[ZarrOptions.setReference]].
 *
 * @param cellType          cell type of the store, which determines its Zarr data type and fill value
 * @param bandNames         band order of the store
 * @param hasTimeDimension  whether the store has a time dimension
 * @param timeAxis          instants (epoch milliseconds) of the store (direct mode) or written by this shard (staged mode)
 * @param initialisedOutput whether this result initialised the store
 * @param tilesWritten      number of tiles of this shard that were saved
 * @param nodeNames         the arrays of the store (bands and coordinates), for the consolidated metadata of [[ZarrWriter.finalizeZarr]]
 * @param stagedContext     present when shards are staged by epoch millisecond and reindexed in [[ZarrWriter.finalizeZarr]]
 * @param outputExtent      spatial extent and CRS of the complete output, used to build the STAC item in [[ZarrWriter.finalizeZarr]]
 * @param startDatetime     requested start datetime fallback for spatial (non-temporal) outputs
 * @param endDatetime       requested end datetime fallback for spatial (non-temporal) outputs
 * @param shardShape        resolved Zarr v3 outer shard shape of the data arrays
 * @param innerChunkShape   resolved Zarr v3 inner chunk shape of the data arrays
 */
class ZarrShardResult(val cellType: CellType,
                      val bandNames: Array[String],
                      val hasTimeDimension: Boolean,
                      val timeAxis: Array[Long],
                      val initialisedOutput: Boolean,
                      val tilesWritten: Long,
                      private[zarr] val nodeNames: Array[String],
                      private[zarr] val stagedContext: Option[StagedZarrContext] = None,
                      private[zarr] val outputExtent: Option[ProjectedExtent] = None,
                      private[zarr] val startDatetime: String = null,
                      private[zarr] val endDatetime: String = null,
                      private[zarr] val shardShape: Array[Int] = Array.emptyIntArray,
                      private[zarr] val innerChunkShape: Array[Int] = Array.emptyIntArray) extends ShardResult {

  def this(cellType: CellType,
           bandNames: Array[String],
           hasTimeDimension: Boolean,
           timeAxis: Array[Long],
           initialisedOutput: Boolean,
           tilesWritten: Long,
           nodeNames: Array[String]) =
    this(cellType, bandNames, hasTimeDimension, timeAxis, initialisedOutput, tilesWritten, nodeNames, None, None, null, null,
      Array.emptyIntArray, Array.emptyIntArray)

  /** Whether shards are staged per epoch millisecond under `.shard_staging` until [[ZarrWriter.finalizeZarr]]. */
  def isStaged: Boolean = stagedContext.isDefined
}
