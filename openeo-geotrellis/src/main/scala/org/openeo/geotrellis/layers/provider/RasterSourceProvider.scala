package org.openeo.geotrellis.layers.provider

import cats.data.NonEmptyList
import geotrellis.raster.{CellType, RasterSource}
import org.openeo.opensearch.OpenSearchResponses.Feature

trait RasterSourceProvider {

  def canProcess(rasterSourceDefinition: RasterSourceDefinition): Boolean

  /**
   * Returns the source for the asset of `rasterSourceDefinition`; `FileLayerProvider` then selects band
   * `rasterSourceDefinition.bandIndex` from it. A provider that already selected the band itself (e.g. because
   * the asset's band order does not match the source's) returns an
   * [[org.openeo.geotrellis.layers.raster_source.IndexedRasterSource]], which is used as is.
   */
  def rasterSource(rasterSourceDefinition: RasterSourceDefinition): RasterSource

  def usePredefinedExtent(rasterSourceDefinition: RasterSourceDefinition): Boolean = false

  /**
   * Optional optimization for providers that can serve several output bands of one feature from a
   * single underlying physical source in one go (e.g. all polarisations of a SAR scene, computed
   * together by one terrain-correction pass). When implemented, `FileLayerProvider` calls this once
   * per feature - for the contiguous run of bands that this provider claims via `canProcess` - instead
   * of invoking `rasterSource` once per band, avoiding redundant re-opening/re-processing of the same
   * underlying data per band.
   *
   * Note: unlike the default per-band path, per-band pixel value scale/offset and cell type overrides
   * (see `ValueOffsetRasterSource`) are NOT applied to sources returned here; the provider is expected
   * to produce final, already-calibrated output bands.
   *
   * @param definitions one `RasterSourceDefinition` per requested output band that this provider
   *                     claims via `canProcess`, in output band order.
   * @return `Some((source, bandIndices))` where `source` is a single multi-band `RasterSource` and
   *         `bandIndices(i)` is the band index within `source` corresponding to `definitions.toList(i)`;
   *         `None` to fall back to the default per-band strategy.
   */
  def multibandRasterSource(definitions: NonEmptyList[RasterSourceDefinition]): Option[(RasterSource, Seq[Int])] = None

  /**
   * Cell type of the NoData placeholder that `FileLayerProvider` inserts for requested band `bandName` of `feature`
   * when it can not be read: no asset declares it (`definition` is None) or the source failed with a soft error.
   * Providers that compute bands themselves (e.g. angle bands derived from metadata) return the cell type of those
   * bands here, so that a placeholder does not turn them into integer NoData. None: not a band of this provider.
   */
  def placeholderCellType(bandName: String, feature: Feature, definition: Option[RasterSourceDefinition]): Option[CellType] = None
}
