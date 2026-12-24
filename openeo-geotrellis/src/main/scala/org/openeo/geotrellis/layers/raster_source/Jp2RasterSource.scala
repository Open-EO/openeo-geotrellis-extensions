package org.openeo.geotrellis.layers.raster_source

import geotrellis.proj4.CRS
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.util.RangeReader
import geotrellis.vector.Extent

/**
 * [[RasterSource]] for JPEG2000 (`.jp2` / `.j2k`) files backed by pure-JVM JP2 metadata parsing
 * ([[Jp2MetadataParser]]) and libopenjp2 JNA windowed decoding ([[OpenJpegDecoder]]).
 *
 * Supports local paths, `s3://`, `http(s)://`, and legacy `/vsis3/` & `/vsicurl/` paths via
 * GeoTrellis [[RangeReader]]. Metadata is loaded lazily so construction, serialization, equality,
 * and hashing never touch the filesystem or network.
 */
case class Jp2RasterSource(
  path: String,
  override val targetCellType: Option[TargetCellType] = None,
  reduceFactor: Int = 0
) extends OverviewCapableRasterSource {

  private lazy val normalizedPath: String = RangeReaderUtils.normalizePath(path)

  @transient private lazy val rangeReader: RangeReader = RangeReaderUtils.openRangeReader(normalizedPath)

  @transient private lazy val jp2Metadata: Jp2MetadataParser.Jp2Metadata =
    Jp2MetadataParser.parse(rangeReader, normalizedPath)

  private def clampedReduceFactor: Int =
    math.max(0, math.min(reduceFactor, jp2Metadata.numDecompLevels))

  override def metadata: RasterMetadata = this

  override def name: SourceName = OpenEoSourcePath(path)

  override def crs: CRS = jp2Metadata.crs

  override def bandCount: Int = jp2Metadata.bandCount

  override def cellType: CellType = dstCellType.getOrElse(jp2Metadata.cellType)

  override def gridExtent: GridExtent[Long] = jp2Metadata.overviewGridExtent(clampedReduceFactor)

  override def resolutions: List[CellSize] = jp2Metadata.resolutions

  override def attributes: Map[String, String] = Map("path" -> path)

  override def attributesForBand(band: Int): Map[String, String] = attributes + ("band_index" -> band.toString)

  override def closestOverview(targetCellSize: CellSize, strategy: OverviewStrategy): RasterSource = {
    val selected = OverviewStrategy.selectOverview(jp2Metadata.resolutions, targetCellSize, strategy)
    val clamped = math.max(0, math.min(selected, jp2Metadata.numDecompLevels))
    if (clamped == reduceFactor) this else copy(reduceFactor = clamped)
  }

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val bounds = gridExtent.gridBoundsFor(extent, clamp = false)
    read(bounds, bands)
  }

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val activeGrid = gridExtent
    bounds.intersection(activeGrid.dimensions).map { intersection =>
      val requestedBands = if (bands.isEmpty) 0 until bandCount else bands
      val tile = OpenJpegDecoder.decodeWindow(
        rangeReader = rangeReader,
        location = normalizedPath,
        metadata = jp2Metadata,
        bounds = intersection,
        bands = requestedBands,
        reduceFactor = clampedReduceFactor
      )
      convertRaster(Raster(tile, activeGrid.extentFor(intersection)))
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
    ReprojectingRasterSource(this, targetCRS, resampleTarget, method, strategy, targetCellType = targetCellType)

  override def resample(
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    ResamplingRasterSource(this, resampleTarget, method, strategy, targetCellType = targetCellType)
}
