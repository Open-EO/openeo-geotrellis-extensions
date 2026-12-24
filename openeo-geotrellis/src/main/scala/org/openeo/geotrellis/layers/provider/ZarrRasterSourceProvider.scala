package org.openeo.geotrellis.layers.provider

import geotrellis.raster.RasterSource
import geotrellis.raster.io.geotiff.OverviewStrategy
import org.openeo.geotrellis.layers.raster_source.{ReprojectingRasterSource, ResamplingRasterSource, ZarrRasterSource}
import org.slf4j.{Logger, LoggerFactory}

object ZarrRasterSourceProvider extends ZarrRasterSourceProvider

class ZarrRasterSourceProvider extends RasterSourceProvider {

  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[ZarrRasterSourceProvider])

  override def canProcess(definition: RasterSourceDefinition): Boolean = {
    definition.dataPath.endsWith(".zarr") || definition.dataPath.startsWith("ZARR:")
  }

  override def rasterSource(definition: RasterSourceDefinition): RasterSource = {
    val (storePath, arrayName) = ZarrRasterSource.parseSource(
      definition.dataPath,
      Option(definition.bandName).filter(_.nonEmpty)
    )
    val baseSource = ZarrRasterSource(storePath, arrayName, targetCellType = definition.targetCellType)
    val sameCrs = definition.feature.crs match {
      case Some(featureCrs) if featureCrs != null => Some(featureCrs == definition.targetExtent.crs)
      case _ => None
    }
    sameCrs match {
      case Some(true) =>
        ResamplingRasterSource(baseSource, definition.alignment, definition.resampleMethod, OverviewStrategy.DEFAULT, targetCellType = definition.targetCellType)
      case _ =>
        ReprojectingRasterSource(baseSource, definition.targetExtent.crs, definition.alignment, definition.resampleMethod, OverviewStrategy.DEFAULT, targetCellType = definition.targetCellType)
    }
  }
}
