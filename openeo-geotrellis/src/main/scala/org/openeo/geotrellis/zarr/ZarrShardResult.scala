package org.openeo.geotrellis.zarr

import geotrellis.raster.CellType
import org.openeo.geotrellis.sharding.ShardResult

/**
 * The [[ShardResult]] of writing one shard of a Zarr output with [[ZarrWriter.saveZarrShard]] or
 * [[ZarrWriter.saveZarrShardSpatial]].
 *
 * The leader creates the structure and metadata of the store. The result of the leader is set as reference of the
 * followers with [[ZarrOptions.setReference]]. Followers have to have a cell type with the same Zarr data type and
 * fill value. [[ZarrWriter.finalizeZarr]] writes the consolidated metadata of the store, from the result of the leader.
 *
 * @param cellType          cell type of the store, which determines its Zarr data type and fill value
 * @param bandNames         band order of the store
 * @param hasTimeDimension  whether the store has a time dimension
 * @param timeAxis          instants (epoch milliseconds) of the time dimension of the store
 * @param initialisedOutput whether this shard created the store (it is the leader)
 * @param tilesWritten      number of chunks this shard wrote
 * @param metadataContent   the metadata files the leader wrote, for the consolidated metadata of [[ZarrWriter.finalizeZarr]]
 */
class ZarrShardResult(val cellType: CellType,
                      val bandNames: Array[String],
                      val hasTimeDimension: Boolean,
                      val timeAxis: Array[Long],
                      val initialisedOutput: Boolean,
                      val tilesWritten: Long,
                      private[zarr] val metadataContent: java.util.HashMap[String, Object]) extends ShardResult {

  /** Kept for openeo-geopyspark-driver versions that do not use [[ShardResult.initialisedOutput]] yet. */
  def metadataWritten: Boolean = initialisedOutput

  /** Kept for openeo-geopyspark-driver versions that do not use [[ShardResult.tilesWritten]] yet. */
  def chunksWritten: Long = tilesWritten
}
