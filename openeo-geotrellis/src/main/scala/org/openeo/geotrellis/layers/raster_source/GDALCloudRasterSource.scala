package org.openeo.geotrellis.layers.raster_source

import geotrellis.proj4.CRS
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.vector.{Extent, MultiPolygon, Polygon}
import org.locationtech.jts.geom.{GeometryFactory, PrecisionModel}

import scala.annotation.tailrec
import scala.collection.mutable
import scala.collection.parallel.CollectionConverters._
import scala.language.postfixOps
import scala.xml.XML

object GDALCloudRasterSource {

  def apply(cloudDataPath: String, metadataPath: String, underlying: RasterSource): GDALCloudRasterSource =
    new GDALCloudRasterSource(cloudDataPath, metadataPath, underlying)

}

class GDALCloudRasterSource(
  val cloudDataPath: String,
  val metadataPath: String,
  val underlying: RasterSource
) extends RasterSource {

  private var cloudPolygons: Option[Seq[Polygon]] = Option.empty
  private val mergedCloudPolygons: mutable.Buffer[Polygon] = mutable.Buffer[Polygon]()

  override def metadata: RasterMetadata = underlying.metadata
  override def name: SourceName = underlying.name
  override def crs: CRS = underlying.crs
  override def bandCount: Int = underlying.bandCount
  override def cellType: CellType = underlying.cellType
  override def gridExtent: GridExtent[Long] = underlying.gridExtent
  override def resolutions: List[CellSize] = underlying.resolutions
  override def attributes: Map[String, String] = underlying.attributes
  override def attributesForBand(band: Int): Map[String, String] = underlying.attributesForBand(band)
  override def targetCellType: Option[TargetCellType] = None

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] =
    underlying.read(extent, bands)

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] =
    underlying.read(bounds, bands)

  override def convert(targetCellType: TargetCellType): RasterSource =
    new GDALCloudRasterSource(cloudDataPath, metadataPath, underlying.convert(targetCellType))

  override protected def reprojection(
    targetCRS: CRS,
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    new GDALCloudRasterSource(cloudDataPath, metadataPath, underlying.reproject(targetCRS, resampleTarget, method, strategy))

  override def resample(
    resampleTarget: ResampleTarget,
    method: ResampleMethod,
    strategy: OverviewStrategy
  ): RasterSource =
    new GDALCloudRasterSource(cloudDataPath, metadataPath, underlying.resample(resampleTarget, method, strategy))

  def readCloudFile(): Seq[Polygon] = {
    if (cloudPolygons.isEmpty) {
      val xmlDoc = XML.load(cloudDataPath)
      // Cloud mask should only contain 2-dimensional points.
      val srsDimensions = (xmlDoc \\ "@srsDimension").map(_.text.toInt)
      if (srsDimensions.exists(_ != 2))
        throw new IllegalArgumentException("MSK_CLOUDS_B00 file contains points that are not 2-dimensional.")

      val posLists = xmlDoc \\ "posList"
      val pointLists = posLists.map(_.text.split(" ").map(_.toDouble).grouped(2).map(l => (l(0), l(1))).toList)
      cloudPolygons = Some(pointLists.map(Polygon(_)))
    }
    cloudPolygons.get
  }

  def getMergedPolygons(dilationDistance: Double): Seq[Polygon] = {
    if (mergedCloudPolygons.isEmpty && readCloudFile().nonEmpty) {
      // Dilate and merge polygons.
      val bufferedPolygons = readCloudFile().par.map(p => new GeometryFactory(new PrecisionModel(1e8)).createGeometry(p).buffer(dilationDistance).asInstanceOf[Polygon]).toBuffer

      @tailrec
      def mergeIntersectingPolygons(polygon: Polygon): Polygon = {
        val intersectingPolygons = bufferedPolygons.filter(p => p.intersects(polygon))
        if (intersectingPolygons.isEmpty) {
          bufferedPolygons -= polygon
          return polygon
        }
        bufferedPolygons --= intersectingPolygons
        var mergedPolygon: Polygon = polygon
        for (iP <- intersectingPolygons) {
          mergedPolygon = mergedPolygon.union(iP) match {
            case _: MultiPolygon => throw new Exception("Intersecting polygons do not merge into single polygon.")
            case x: Polygon => x
          }
        }
        mergeIntersectingPolygons(mergedPolygon)
      }

      while (bufferedPolygons.nonEmpty) {
        mergedCloudPolygons += mergeIntersectingPolygons(bufferedPolygons.head)
      }

      // Delete polygons to save memory.
      cloudPolygons = Option.empty
    }
    mergedCloudPolygons.toVector
  }

  def readExtent(): Extent = {
    val xmlDoc = XML.load(metadataPath)
    val geoCoding = xmlDoc \ "Geometric_Info" \ "Tile_Geocoding"
    val position = geoCoding \ "Geoposition"  filter (va=>(va \ "@resolution" toString) == "10")
    val ulx = (position \ "ULX").text.toDouble
    val uly = (position \ "ULY").text.toDouble
    Extent(ulx,uly-(10*10980),ulx+(10*10980),uly)
  }
}
