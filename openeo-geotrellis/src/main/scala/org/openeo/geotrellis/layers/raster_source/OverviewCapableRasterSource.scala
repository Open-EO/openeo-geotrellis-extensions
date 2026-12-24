package org.openeo.geotrellis.layers.raster_source

import geotrellis.raster.{CellSize, RasterSource}
import geotrellis.raster.io.geotiff.OverviewStrategy

/**
 * Marker trait for [[RasterSource]] implementations that can serve reduced-resolution overviews
 * (such as JPEG2000 decomposition levels).
 */
trait OverviewCapableRasterSource extends RasterSource {
  def closestOverview(targetCellSize: CellSize, strategy: OverviewStrategy): RasterSource
}
