package org.openeo.geotrellis.layers.provider

import geotrellis.raster.{GridExtent, RasterSource, TargetRegion}
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.vector.Extent
import org.openeo.geotrellis.layers.raster_source.{HDF4RasterSource, ReprojectingRasterSource}
import org.slf4j.{Logger, LoggerFactory}

object HDFRasterSourceProvider extends HDFRasterSourceProvider

class HDFRasterSourceProvider extends RasterSourceProvider {

  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[HDFRasterSourceProvider])

  override def canProcess(definition: RasterSourceDefinition): Boolean = {
    definition.dataPath.contains(".hdf")
  }

  private[provider] def gridNameFor(definition: RasterSourceDefinition): String = {
    val collectionId = definition.feature.collectionId
    collectionId match {
      case "modis-aqua-myd09a1" => "MOD_Grid_500m_Surface_Reflectance"
      case "modis-aqua-myd09q1" => "MOD_Grid_250m_Surface_Reflectance"
      case "modis-aqua-myd10a1" => "MOD_Grid_Snow_500m"
      case "modis-aqua-myd10a2" => "MOD_Grid_Snow_500m"
      case "modis-aqua-myd11a1" => "MODIS_Grid_Daily_1km_LST"
      case "modis-aqua-myd11a2" => "MODIS_Grid_8Day_1km_LST"
      case "modis-aqua-myd13a1" => "MODIS_Grid_16DAY_500m_VI"
      case "modis-aqua-myd13a2" => "MODIS_Grid_16DAY_1km_VI"
      case "modis-aqua-myd13q1" => "MODIS_Grid_16DAY_250m_500m_VI"
      case "modis-aqua-myd14a1" => "MODIS_Grid_Daily_Fire"
      case "modis-aqua-myd14a2" => "MODIS_Grid_8Day_Fire"
      case "modis-aqua-myd15a2h" => "MOD_Grid_MOD15A2H"
      case "modis-aqua-myd16a3gf" => "MOD_Grid_MOD16A3"
      case "modis-aqua-myd17a2h" => "MOD_Grid_MOD17A2H"
      case "modis-aqua-myd17a2hgf" => "MOD_Grid_MOD17A2H"
      case "modis-aqua-myd17a3hgf" => "MOD_Grid_MOD17A3H"
      case "modis-aqua-myd21a2" => "MODIS_Grid_8Day_1km_LST21"
      case "modis-terra-mod09a1" => "MOD_Grid_500m_Surface_Reflectance"
      case "modis-terra-mod09q1" => "MOD_Grid_250m_Surface_Reflectance"
      case "modis-terra-mod10a1" => "MOD_Grid_Snow_500m"
      case "modis-terra-mod10a2" => "MOD_Grid_Snow_500m"
      case "modis-terra-mod11a1" => "MODIS_Grid_Daily_1km_LST"
      case "modis-terra-mod11a2" => "MODIS_Grid_8Day_1km_LST"
      case "modis-terra-mod13a1" => "MODIS_Grid_16DAY_500m_VI"
      case "modis-terra-mod13a2" => "MODIS_Grid_16DAY_1km_VI"
      case "modis-terra-mod13q1" => "MODIS_Grid_16DAY_250m_500m_VI"
      case "modis-terra-mod14a1" => "MODIS_Grid_Daily_Fire"
      case "modis-terra-mod14a2" => "MODIS_Grid_8Day_Fire"
      case "modis-terra-mod15a2h" => "MOD_Grid_MOD15A2H"
      case "modis-terra-mod16a2gf" => "MOD_Grid_MOD16A2"
      case "modis-terra-mod16a3gf" => "MOD_Grid_MOD16A3"
      case "modis-terra-mod17a2h" => "MOD_Grid_MOD17A2H"
      case "modis-terra-mod17a2hgf" => "MOD_Grid_MOD17A2H"
      case "modis-terra-mod17a3hgf" => "MOD_Grid_MOD17A3H"
      case "modis-terra-mod21a2" => "MODIS_Grid_8Day_1km_LST21"
      case "modis-terraaqua-mcd12q1" => "MCD12Q1"
      case "modis-terraaqua-mcd12q2" => "MCD12Q2"
      case "modis-terraaqua-mcd15a2h" => "MOD_Grid_MOD15A2H"
      case "modis-terraaqua-mcd15a3h" => "MOD_Grid_MCD15A3H"
      case "modis-terraaqua-mcd43a4" => "MOD_Grid_BRDF"
      case "modis-terraaqua-mcd64a1" => "MOD_Grid_Monthly_500m_DB_BA"
      case _ => throw new NotImplementedError(s"HDFRasterSource: Collection with collection id $collectionId is currently not supported for HDF files with data path ${definition.dataPath}")
    }
  }

  override def rasterSource(definition: RasterSourceDefinition): RasterSource = {
    val gridName = gridNameFor(definition)
    val baseSource = HDF4RasterSource(definition.dataPath, gridName, definition.bandName, targetCellType = definition.targetCellType)
    val ext = definition.targetExtent.extent
    val cs = definition.theResolution
    val cols = math.max(1L, math.round(ext.width / cs.width))
    val rows = math.max(1L, math.round(ext.height / cs.height))
    val targetGrid = GridExtent[Long](
      Extent(ext.xmin, ext.ymax - rows * cs.height, ext.xmin + cols * cs.width, ext.ymax),
      cs
    )
    ReprojectingRasterSource(
      baseSource,
      definition.targetExtent.crs,
      TargetRegion(targetGrid),
      definition.resampleMethod,
      OverviewStrategy.DEFAULT,
      targetCellType = definition.targetCellType
    )
  }
}
