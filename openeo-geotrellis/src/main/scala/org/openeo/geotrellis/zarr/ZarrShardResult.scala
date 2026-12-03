package org.openeo.geotrellis.zarr

/**
 * The result of writing one shard of a Zarr output with [[ZarrWriter.saveZarrShard]] or
 * [[ZarrWriter.saveZarrShardSpatial]].
 *
 * A sharded Zarr output is written in three steps:
 *  1. Leader: shards are written one by one without a reference, until one has data. That shard creates the structure
 *     and metadata of the store (`metadataWritten`). The shards before it have no data and write nothing.
 *  1. Followers: the result of the leader is set as reference of all other shards (see [[ZarrOptions.setReference]]),
 *     which are written in parallel. They are validated against it (data type, fill value and bands) and write their
 *     chunks on its time axis.
 *  1. [[ZarrWriter.finalizeZarr]] writes the consolidated metadata of the store, from the result of the leader.
 *
 * The result of a follower repeats the values of the leader, but for `metadataWritten` and `chunksWritten`.
 *
 * @param zarrType         Zarr data type of the store (e.g. `<f4`); followers have to have the same
 * @param fillValue        nodata value of the store, as text (empty if there is none); followers have to have the same
 * @param bandNames        band order of the store; followers have to have the same
 * @param hasTimeDimension whether the store has a time dimension
 * @param timeAxis         instants (epoch milliseconds) of the time dimension, taken from the data of the leader;
 *                         a follower with an instant that is not on it fails
 * @param metadataWritten  whether this shard created the store (it is the leader)
 * @param chunksWritten    number of chunks this shard wrote
 * @param metadataContent  the metadata files the leader wrote, for the consolidated metadata of [[ZarrWriter.finalizeZarr]]
 */
class ZarrShardResult(val zarrType: String,
                      val fillValue: String,
                      val bandNames: Array[String],
                      val hasTimeDimension: Boolean,
                      val timeAxis: Array[Long],
                      val metadataWritten: Boolean,
                      val chunksWritten: Long,
                      private[zarr] val metadataContent: java.util.HashMap[String, Object]) {
  /** Whether this shard wrote no chunks. */
  def isEmpty: Boolean = chunksWritten == 0

  private[zarr] def timeIndex: Map[Long, Int] = timeAxis.zipWithIndex.toMap

  override def toString = s"ZarrShardResult($zarrType, ${timeAxis.length} instants, $chunksWritten chunks, metadataWritten=$metadataWritten)"
}
