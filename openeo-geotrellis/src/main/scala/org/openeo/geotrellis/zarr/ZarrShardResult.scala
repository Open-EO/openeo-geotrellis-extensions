package org.openeo.geotrellis.zarr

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
