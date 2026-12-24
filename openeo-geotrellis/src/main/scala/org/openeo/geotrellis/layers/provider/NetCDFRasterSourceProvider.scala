package org.openeo.geotrellis.layers.provider

import geotrellis.raster.{RasterExtent, RasterSource, ResampleTarget, TargetRegion}
import geotrellis.raster.io.geotiff.OverviewStrategy
import org.openeo.geotrellis.layers.raster_source.{GDALCloudRasterSource, NetCDFRasterSource, ReprojectingRasterSource, ResamplingRasterSource}
import org.slf4j.{Logger, LoggerFactory}

object NetCDFRasterSourceProvider extends NetCDFRasterSourceProvider

class NetCDFRasterSourceProvider extends RasterSourceProvider {

  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[NetCDFRasterSourceProvider])

  override def canProcess(rasterSourceDefinition: RasterSourceDefinition): Boolean = {
    val dataPath = rasterSourceDefinition.dataPath
    dataPath.contains("NETCDF:")
  }

  override def rasterSource(definition: RasterSourceDefinition): RasterSource = {
    val dataPath = definition.dataPath
    val alignment: ResampleTarget =
      definition.featureExtentInLayout
        .map(ge => TargetRegion(RasterExtent(ge.extent, ge.cellSize)))
        .getOrElse(definition.alignment)

    val source = NetCDFRasterSource.fromSource(dataPath, targetCellType = definition.targetCellType)
    val sameCrs = definition.feature.crs match {
      case Some(featureCrs) if featureCrs != null => Some(featureCrs == definition.targetExtent.crs)
      case _ => None
    }
    val alignedSource: RasterSource = sameCrs match {
      case Some(true) =>
        ResamplingRasterSource(source, alignment, definition.resampleMethod, OverviewStrategy.DEFAULT, targetCellType = definition.targetCellType)
      case _ =>
        ReprojectingRasterSource(source, definition.targetExtent.crs, alignment, definition.resampleMethod, OverviewStrategy.DEFAULT, targetCellType = definition.targetCellType)
    }

    definition.cloudPath match {
      case Some((cloudDataPath, metadataPath)) =>
        logger.debug(s"cloudpath: ${definition.cloudPath}")
        GDALCloudRasterSource(cloudDataPath.replace("/vsis3", ""), vsisToHttpsCreo(metadataPath), alignedSource)
      case None =>
        alignedSource
    }
  }

  override def usePredefinedExtent(definition: RasterSourceDefinition): Boolean = {
    false
  }

  private def vsisToHttpsCreo(path: String): String = {
    if (path.startsWith("/vsicurl/")) path.replaceFirst("/vsicurl/", "")
    else if (path.startsWith("/vsis3/eodata/"))
      path.replaceFirst("/vsis3/eodata/", "https://finder.creodias.eu/files/")
    else if (path.startsWith("/eodata/"))
      path.replaceFirst("/eodata/", "https://zipper.creodias.eu/get-object?path=/")
    else if (path.startsWith("http")) path
    else {
      logger.warn("unexpected path: " + path)
      path
    }
  }

}
