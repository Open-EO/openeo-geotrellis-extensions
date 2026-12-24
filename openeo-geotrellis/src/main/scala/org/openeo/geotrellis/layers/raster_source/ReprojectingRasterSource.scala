package org.openeo.geotrellis.layers.raster_source

import geotrellis.proj4.{CRS, Proj4Transform, Transform}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.reproject.{RasterRegionReproject, Reproject, ReprojectRasterExtent}
import geotrellis.raster.resample.ResampleMethod
import geotrellis.vector.Extent

/**
 * Generic reprojecting [[RasterSource]] wrapper for non-GeoTIFF JVM raster sources
 * (JP2, NetCDF, HDF4, Zarr).
 *
 * Uses lazy metadata access so construction, serialization, equality, and hashing do not open the underlying file.
 */
case class ReprojectingRasterSource(
  baseSource: RasterSource,
  crs: CRS,
  resampleTarget: ResampleTarget = DefaultTarget,
  resampleMethod: ResampleMethod = ResampleMethod.DEFAULT,
  strategy: OverviewStrategy = OverviewStrategy.DEFAULT,
  errorThreshold: Double = 0.0,
  override val targetCellType: Option[TargetCellType] = None
) extends RasterSource {

  @transient private lazy val baseCRS: CRS = baseSource.crs
  @transient private lazy val baseGridExtent: GridExtent[Long] = baseSource.gridExtent

  @transient protected lazy val transform: (Double, Double) => (Double, Double) = Transform(baseCRS, crs)
  @transient private lazy val backTransform: (Double, Double) => (Double, Double) = Transform(crs, baseCRS)

  @transient override lazy val gridExtent: GridExtent[Long] = {
    if (baseCRS == crs) {
      resampleTarget(baseGridExtent)
    } else {
      lazy val reprojectedRasterExtent =
        ReprojectRasterExtent(
          baseGridExtent,
          transform,
          Reproject.Options.DEFAULT.copy(method = resampleMethod, errorThreshold = errorThreshold)
        )
      resampleTarget(reprojectedRasterExtent)
    }
  }

  @transient private lazy val overviewSource: RasterSource = baseSource match {
    case capable: OverviewCapableRasterSource =>
      if (baseCRS == crs) {
        capable.closestOverview(gridExtent.cellSize, strategy)
      } else {
        resampleTarget match {
          case DefaultTarget => capable.closestOverview(baseGridExtent.cellSize, strategy)
          case _ =>
            val estimatedSource = ReprojectRasterExtent(gridExtent, backTransform)
            capable.closestOverview(estimatedSource.cellSize, strategy)
        }
      }
    case _ => baseSource
  }

  override def resolutions: List[CellSize] =
    baseSource.resolutions.map { cs =>
      val ge = GridExtent[Long](baseGridExtent.extent, cs)
      ReprojectRasterExtent(ge, transform, Reproject.Options.DEFAULT).cellSize
    }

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
      val targetRasterExtent = RasterExtent(
        extent = targetExtent,
        cols = targetPixelBounds.width.toInt,
        rows = targetPixelBounds.height.toInt
      )
      val source = overviewSource

      if (baseCRS == crs) {
        if (source.gridExtent == gridExtent) {
          source.read(targetPixelBounds, bands).map { sourceRaster =>
            val prepared = convertRaster(sourceRaster)
            if (prepared.cellType == cellType) prepared else prepared.mapTile(_.convert(cellType))
          }
        } else {
          val padX = math.max(cellSize.width, source.cellSize.width)
          val padY = math.max(cellSize.height, source.cellSize.height)
          val sourceBounds = source.gridExtent.gridBoundsFor(targetExtent.buffer(padX, padY))
          source.read(sourceBounds, bands).map { sourceRaster =>
            val prepared = convertRaster(sourceRaster)
            val resampled = prepared.resample(targetRasterExtent, resampleMethod)
            if (resampled.cellType == cellType) resampled else resampled.mapTile(_.convert(cellType))
          }
        }
      } else {
        val bufferedTargetExtent = targetExtent.buffer(cellSize.width, cellSize.height)
        val sourceEnvelope = Proj4Transform.synchronized(
          bufferedTargetExtent.reprojectAsPolygon(backTransform, 0.001).getEnvelopeInternal
        )
        val sourceExtent = Extent(sourceEnvelope.getMinX, sourceEnvelope.getMinY, sourceEnvelope.getMaxX, sourceEnvelope.getMaxY)
        val sourceBounds = source.gridExtent.gridBoundsFor(sourceExtent)

        source.read(sourceBounds, bands).map { sourceRaster =>
          val prepared = convertRaster(sourceRaster)
          val rr = implicitly[RasterRegionReproject[MultibandTile]]
          val reprojected = rr.regionReproject(
            prepared,
            baseCRS,
            crs,
            targetRasterExtent,
            targetRasterExtent.extent.toPolygon(),
            resampleMethod,
            errorThreshold
          )
          if (reprojected.cellType == cellType) reprojected else reprojected.mapTile(_.convert(cellType))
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
    copy(crs = targetCRS, resampleTarget = resampleTarget, resampleMethod = method, strategy = strategy)

  override def resample(
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    copy(resampleTarget = resampleTarget, resampleMethod = method, strategy = strategy)
}
