package org.openeo.geotrellis.layers.raster_source

import geotrellis.proj4.CRS
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.vector.Extent

/**
 * Generic resampling [[RasterSource]] wrapper for non-GeoTIFF JVM raster sources
 * (JP2, NetCDF, HDF4, Zarr).
 *
 * Uses lazy metadata access so construction, serialization, equality, and hashing do not open the underlying file.
 */
case class ResamplingRasterSource(
  baseSource: RasterSource,
  resampleTarget: ResampleTarget,
  method: ResampleMethod = ResampleMethod.DEFAULT,
  strategy: OverviewStrategy = OverviewStrategy.DEFAULT,
  override val targetCellType: Option[TargetCellType] = None
) extends RasterSource {

  @transient private lazy val overviewSource: RasterSource = baseSource match {
    case capable: OverviewCapableRasterSource => capable.closestOverview(gridExtent.cellSize, strategy)
    case _ => baseSource
  }

  override def crs: CRS = baseSource.crs

  @transient override lazy val gridExtent: GridExtent[Long] = resampleTarget(baseSource.gridExtent)

  override def resolutions: List[CellSize] = baseSource.resolutions

  override def name: SourceName = baseSource.name

  override def metadata: RasterMetadata = this

  override def bandCount: Int = baseSource.bandCount

  override def cellType: CellType = dstCellType.getOrElse(baseSource.cellType)

  override def attributes: Map[String, String] = baseSource.attributes

  override def attributesForBand(band: Int): Map[String, String] = baseSource.attributesForBand(band)

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val bounds = gridExtent.gridBoundsFor(extent, clamp = false)
    read(bounds, bands)
  }

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    bounds.intersection(dimensions).flatMap { targetPixelBounds =>
      val targetExtent = gridExtent.extentFor(targetPixelBounds)
      val source = overviewSource
      if (source.gridExtent == gridExtent) {
        source.read(targetPixelBounds, bands).map { sourceRaster =>
          val prepared = convertRaster(sourceRaster)
          if (prepared.cellType == cellType) prepared else prepared.mapTile(_.convert(cellType))
        }
      } else {
        val padX = math.max(cellSize.width, source.cellSize.width)
        val padY = math.max(cellSize.height, source.cellSize.height)
        val bufferedTargetExtent = targetExtent.buffer(padX, padY)
        val sourceBounds = source.gridExtent.gridBoundsFor(bufferedTargetExtent)
        val targetRasterExtent = RasterExtent(targetExtent, targetPixelBounds.width.toInt, targetPixelBounds.height.toInt)

        source.read(sourceBounds, bands).map { sourceRaster =>
          val prepared = convertRaster(sourceRaster)
          val resampled = prepared.resample(targetRasterExtent, method)
          if (resampled.cellType == cellType) resampled else resampled.mapTile(_.convert(cellType))
        }
      }
    }
  }

  override def convert(targetCellType: TargetCellType): RasterSource =
    copy(targetCellType = Some(targetCellType))

  override protected def reprojection(
    targetCRS: CRS,
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    ReprojectingRasterSource(baseSource, targetCRS, resampleTarget, method, strategy, targetCellType = targetCellType)

  override def resample(
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    copy(resampleTarget = resampleTarget, method = method, strategy = strategy)
}
