package org.openeo.geotrellis.zarr

import geotrellis.raster.CellType

/**
 * Result of writing a region of a Zarr store (see [[ZarrWriter.writeRegion]]).
 *
 * The first region with data initialises the store: its result has to be passed as `reference` when writing the other
 * regions, which are validated against it, and to [[ZarrWriter.finalizeZarr]].
 *
 * @param timeAxis         instants of the time dimension of the store (empty without a time dimension)
 * @param initialisedStore whether writing this region created the structure and metadata of the store
 */
class ZarrRegionResult(val zarrType: String,
                       val fillValue: String,
                       val bandNames: Array[String],
                       val hasTimeDimension: Boolean,
                       val timeAxis: Array[Long],
                       val initialisedStore: Boolean,
                       val chunksWritten: Long,
                       private[zarr] val cellType: CellType,
                       private[zarr] val metadataContent: java.util.HashMap[String, Object]) {
  def isEmpty: Boolean = chunksWritten == 0

  private[zarr] def timeIndex: Map[Long, Int] = timeAxis.zipWithIndex.toMap

  override def toString = s"ZarrRegionResult($zarrType, ${timeAxis.length} instants, $chunksWritten chunks, initialisedStore=$initialisedStore)"
}
