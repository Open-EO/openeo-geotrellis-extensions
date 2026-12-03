package org.openeo.geotrellis.zarr

import geotrellis.layer.{Boundable, Bounds, KeyBounds, SpaceTimeKey, SpatialComponent, TemporalKey, TileLayerMetadata}
import geotrellis.proj4.CRS
import geotrellis.vector.Extent

import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import scala.reflect.ClassTag


trait ZarrAttributes extends Serializable {
  def toMap: java.util.Map[String,Object]
}

private object ZarrAttributes {
  private val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'")

  val timeUnits: String = "milliseconds since " + TemporalKey(0).time.format(DateTimeFormatter.ofPattern("MM/dd/yyyy - HH:mm:ss"))

  def formatDateTime(time: ZonedDateTime): String = time.format(dateTimeFormatter)
}

class variableAttribute(name:String) extends ZarrAttributes {
  def toMap:java.util.Map[String,Object] ={
    val varMap = new java.util.HashMap[String,Object]()
    varMap.put("_ARRAY_DIMENSIONS",Array[String](name))
    if (name=="time"){
      varMap.put("units", ZarrAttributes.timeUnits)
      varMap.put("calendar", "proleptic_gregorian")
    }
    varMap
  }
}

class dataAttribute[K: SpatialComponent: Boundable : ClassTag](metadata: TileLayerMetadata[K], bbox: Extent, rows: Int, cols: Int, zarrOptions: ZarrOptions,hasTempDim:Boolean, timeAxis: Option[Array[Long]] = None) extends ZarrAttributes {
  private val crs: CRS = metadata.crs
  private val dimensions: Array[String] = Array("y","x")
  private val hasTemp: Boolean = hasTempDim

  def toMap:java.util.HashMap[String,Object] = {
    val attributes = new java.util.HashMap[String,Object]()
    addDimensions(attributes)
    addCrs(attributes)
    addExtent(attributes)
  }

  private def addCrs(attributes:java.util.HashMap[String,Object]):java.util.HashMap[String,Object] = {
    val crsMap = new java.util.HashMap[String,Object]()
    if (crs.toWKT().isDefined) crsMap.put("wkt",crs.toWKT().get)
    crsMap.put("code",crs.proj4jCrs.getName)
    crsMap.put("proj:bbox",Array(bbox.xmin,bbox.ymin,bbox.xmax,bbox.ymax))
    crsMap.put("proj:shape",Array(rows,cols))
    attributes.put("_CRS",crsMap)
    attributes
  }

  private def addDimensions(attributes: java.util.HashMap[String,Object]): java.util.HashMap[String,Object] = {
    val tempDim = if (hasTemp) {"time" +: dimensions} else dimensions
    attributes.put("_ARRAY_DIMENSIONS", tempDim)
    attributes
  }

  private def addExtent(attributes: java.util.HashMap[String,Object]): java.util.HashMap[String,Object] = {
    val extent = new java.util.HashMap[String,Object]()
    if (hasTemp) {
      val tempExtent =  new java.util.HashMap[String,Object]()
      if (timeAxis.exists(_.nonEmpty)) {
        // the metadata of a shard only knows about its own part of the data
        def format(instant: Long): String = ZarrAttributes.formatDateTime(TemporalKey(instant).time)
        tempExtent.put("interval", Array(Array(format(timeAxis.get.min), format(timeAxis.get.max))))
        extent.put("temporal", tempExtent)
      } else if (metadata.bounds.nonEmpty) {
        val key = metadata.bounds.get.asInstanceOf[KeyBounds[SpaceTimeKey]]
        val minTemp = ZarrAttributes.formatDateTime(key.minKey.temporalKey.time)
        val maxTemp = ZarrAttributes.formatDateTime(key.maxKey.temporalKey.time)
        tempExtent.put("interval", Array(Array(minTemp, maxTemp)))
        extent.put("temporal", tempExtent)
      }
    }
    val spatialExtent =  new java.util.HashMap[String,Object]()
    spatialExtent.put("bbox", Array(Array(bbox.xmin,bbox.ymin,bbox.xmax,bbox.ymax)))
    extent.put("spatial",spatialExtent)
    attributes.put("extent",extent)
    attributes
  }
}
