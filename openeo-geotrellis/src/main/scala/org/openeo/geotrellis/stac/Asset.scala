package org.openeo.geotrellis.stac

import geotrellis.raster.CellType
import geotrellis.vector.ProjectedExtent
import org.openeo.geotrellis.stac

import java.util

/**
 * A STAC asset.
 *
 * @param href           location of the asset
 * @param cellType       GeoTrellis cell type of the asset's data, emitted as `data_type` and `nodata`
 *                       unsupported cell types throw an `IllegalArgumentException`
 * @param mediaType      STAC `type` of the asset
 * @param bandNames      names of the bands in the asset, emitted as `bands`
 * @param bandStatistics statistics per band name, added to the matching entry of `bands`
 * @param shape          (rows, cols), emitted as `proj:shape`
 */
case class Asset(href: String, cellType: CellType, mediaType: String,
                 bandNames: Seq[String] = Seq.empty,
                 bandStatistics: collection.Map[String, util.HashMap[String, Any]] = Map.empty,
                 shape: Array[Int] = null,
                 roles: util.List[String] = new util.ArrayList[String](util.Arrays.asList("data"))) {
  def dataType: String = stac.dataType(cellType)
  def nodata: java.lang.Number = stac.nodata(cellType)

  /** @param projectedExtent the extent and CRS of the owning item, emitted as `proj:bbox` and `proj:epsg`; skipped if null */
  def toStacMap(projectedExtent: ProjectedExtent): util.Map[String, Any] = {
    val result = new util.LinkedHashMap[String, Any]()
    result.put("href", href)
    result.put("type", mediaType)
    result.put("roles", roles)
    result.put("data_type", dataType)

    nodata match {
      case null =>
      case n if n.doubleValue.isNaN => result.put("nodata", "nan") // not representable as a JSON number
      case n => result.put("nodata", n)
    }

    if (bandNames.nonEmpty) {
      val bands = new util.ArrayList[util.HashMap[String, Any]]()
      bandNames.foreach { name =>
        val band = new util.HashMap[String, Any]()
        band.put("name", name)
        bandStatistics.get(name).foreach(stats => band.put("statistics", stats))
        bands.add(band)
      }
      result.put("bands", bands)
      result.put("raster:bands", bands) // duplicate of `bands` for consumers of the pre-1.1 raster extension
    }

    if (projectedExtent != null) {
      result.put("proj:bbox", Array(projectedExtent.extent.xmin, projectedExtent.extent.ymin, projectedExtent.extent.xmax, projectedExtent.extent.ymax))
      projectedExtent.crs.epsgCode.foreach(epsg => result.put("proj:epsg", epsg))
    }
    if (shape != null) result.put("proj:shape", shape)

    result
  }
}
