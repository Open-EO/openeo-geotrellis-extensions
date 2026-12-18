package org.openeo.geotrellis.layers

import com.google.common.cache.{CacheBuilder, CacheLoader}
import geotrellis.layer.{Boundable, KeyExtractor, SpaceTimeKey, SpatialKey, TemporalKeyExtractor, TileLayerMetadata, ZoomedLayoutScheme, _}
import geotrellis.proj4.LatLng
import geotrellis.raster.gdal.{GDALRasterSource, GDALWarpOptions}
import geotrellis.raster.{MultibandTile, RasterRegion, RasterSource, SourceName, SourcePath}
import geotrellis.spark._
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.store.hadoop.util.HdfsUtils
import geotrellis.util._
import geotrellis.vector._
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.{Partitioner, SparkContext}
import org.openeo.geotrellis.ProjectedPolygons
import org.openeo.geotrelliscommon.{DataCubeParameters, DatacubeSupport}

import java.io.IOException
import java.time.{LocalDate, ZoneId, ZonedDateTime}
import java.util.concurrent.TimeUnit.HOURS
import scala.annotation.unused
import scala.util.matching.Regex

object GlobalNetCdfFileLayerProvider {
  private val crs = LatLng
  private val layoutScheme = ZoomedLayoutScheme(crs, 256)

  private def deriveDate(filename: String, date: Regex): ZonedDateTime = filename match {
    case date(year, month, day) => LocalDate.of(year.toInt, month.toInt, day.toInt).atStartOfDay(ZoneId.of("UTC"))
  }

  private val pathsCache = CacheBuilder
    .newBuilder()
    .expireAfterWrite(1, HOURS)
    .build(new CacheLoader[String, List[Path]] {
      override def load(dataGlob: String): List[Path] =
        HdfsUtils.listFiles(new Path(s"file:$dataGlob"), new Configuration)
    })
}

// still needed by the timeseries service
class GlobalNetCdfFileLayerProvider(protected val dataGlob: String, bandName: String,
                                    protected val dateRegex: Regex)
  extends LayerProvider {
  import GlobalNetCdfFileLayerProvider._

  lazy val maxZoom: Int = {
    val (_, newestRasterSource) = queryAll().last
    try{
      layoutScheme.levelFor(newestRasterSource.extent, newestRasterSource.cellSize).zoom
    }  catch {
      case e: Exception => throw new IOException(s"Error while reading extent of: ${newestRasterSource.name.toString}", e)
    }
  }

  protected def queryAll(): Array[(ZonedDateTime, RasterSource)] = {
    val datedPaths = paths
      .map(path => deriveDate(path.toUri.getPath, dateRegex) -> path.toUri.getPath)
      .groupBy { case (date, _) => date }
      .view.mapValues(_.map { case (_, path) => path }.max) // take RTxs into account

    datedPaths
      .toArray
      .sortWith { case ((d1, _), (d2, _)) => d1 isBefore d2 }
      .map { case (date, path) => date -> GDALRasterSource(s"""NETCDF:"$path":$bandName""",GDALWarpOptions(alignTargetPixels = false)) }
  }

  override def readMultibandTileLayer(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent = null,
                                      zoom: Int = Int.MaxValue, sc: SparkContext): MultibandTileLayerRDD[SpaceTimeKey] = {
    val projectedPolygons = ProjectedPolygons(Array(MultiPolygon(boundingBox.extent.toPolygon())), boundingBox.crs)
    readMultibandTileLayer(from, to, projectedPolygons, zoom, sc,Option.empty[DataCubeParameters])
  }

  def readMultibandTileLayer(from: ZonedDateTime, to: ZonedDateTime, projectedPolygons: ProjectedPolygons, zoom: Int,
                             sc: SparkContext, datacubeParams : Option[DataCubeParameters])
  : MultibandTileLayerRDD[SpaceTimeKey] = {
    val rasterSources = query(from, to)
    println("Creating datacube: " + datacubeParams)
    if (rasterSources.isEmpty) throw new IllegalArgumentException("no fitting raster sources found")

    val sources = sc.parallelize(rasterSources.toIndexedSeq)

    val dateRegex = this.dateRegex
    val parseTime: SourceName => ZonedDateTime =
      sourceName => GlobalNetCdfFileLayerProvider.deriveDate(sourceName.asInstanceOf[SourcePath].value, dateRegex)
    val keyExtractor = TemporalKeyExtractor.fromPath(parseTime)

    val reprojectedPolygons = projectedPolygons.polygons.map(_.reproject(projectedPolygons.crs, crs))

    implicit val _sc: SparkContext = sc // TODO: clean up

    tiledLayerRDD(
      sources,
      keyExtractor,
      reprojectedPolygons.toIndexedSeq,
      from,
      to,
      zoom,
      datacubeParams
    )
  }

  private def query(from: ZonedDateTime, to: ZonedDateTime): Array[RasterSource] = {
    queryAll()
      .dropWhile { case (date, _) => date isBefore from }
      .takeWhile  { case (date, _) => !(date isAfter to) }
      .map { case (_, rasterSource) => rasterSource }
  }

  protected def paths: List[Path] = pathsCache.get(dataGlob)

  private def tiledLayerRDD[ M: Boundable](
                                           sources: RDD[RasterSource],
                                           keyExtractor: KeyExtractor.Aux[SpaceTimeKey, M],
                                           polygons: Seq[MultiPolygon],
                                           from:ZonedDateTime,
                                           to:ZonedDateTime,
                                           zoom: Int,
                                           datacubeParams : Option[DataCubeParameters],
                                           partitioner: Option[Partitioner] = None
                                         )(implicit sc: SparkContext): MultibandTileLayerRDD[SpaceTimeKey] = {

    val polygonsExtent = polygons.extent // TODO: can be done on Spark too

    val aSource = sources.take(1).head
    val cellType = aSource.cellType
    val resolution = aSource.cellSize
    val theLayoutScheme =
      if(datacubeParams.isDefined) {
        if(datacubeParams.get.layoutScheme == "FloatingLayoutScheme") FloatingLayoutScheme(datacubeParams.get.tileSize) else layoutScheme
      } else{
        layoutScheme
      }

    val multiple_polygons_flag = polygons.length > 1
    val layerMetadata = DatacubeSupport.layerMetadata(
      ProjectedExtent(polygonsExtent,crs), from, to, zoom min maxZoom, cellType, theLayoutScheme,
      resolution,datacubeParams.flatMap(_.globalExtent), multiple_polygons_flag
    )

    val tiledLayoutSourceRDD =
      sources.map { rs =>
        val m = keyExtractor.getMetadata(rs)
        val tileKeyTransform: SpatialKey => SpaceTimeKey = { sk => keyExtractor.getKey(m, sk) }
        rs.tileToLayout(layerMetadata, tileKeyTransform)
      }


    val requiredKeys = sc.parallelize(polygons).clipToGrid(layerMetadata).groupByKey()

    val rasterRegionRDD: RDD[(SpaceTimeKey, RasterRegion)] =
      tiledLayoutSourceRDD.flatMap { tiledLayoutSource =>
        tiledLayoutSource
          .keyedRasterRegions()
          .filter { case (key, _) =>
            val keyExtent = key.getComponent[SpatialKey].extent(layerMetadata)
            keyExtent intersects polygonsExtent
          }
      }

    val spatiallyKeyedRasterRegionRDD: RDD[(SpatialKey, (SpaceTimeKey, RasterRegion))] = rasterRegionRDD
      .map { case keyedRasterRegion @ (key, _) => (key.getComponent[SpatialKey], keyedRasterRegion ) }

    val filteredRdd = spatiallyKeyedRasterRegionRDD.join(requiredKeys)
      .mapValues { case (keyedRasterRegion, _) => keyedRasterRegion }
      .values

    val thePartitioner: Partitioner = if(partitioner.isDefined) {
      partitioner.get
    }else if(datacubeParams.isDefined){
      FileLayerProvider.createPartitioner(datacubeParams, requiredKeys, tiledLayoutSourceRDD, layerMetadata).get
    }else{
      SpacePartitioner(layerMetadata.bounds)
    }


    val tiledRDD: RDD[(SpaceTimeKey, MultibandTile)] =
      filteredRdd
        .groupByKey(thePartitioner)
        .mapValues { iter =>
          MultibandTile( // TODO: use our version? (see org.openeo.geotrellis.geotiff.PyramidFactory.tiledLayerRDD)
            iter.flatMap { _.raster.toSeq.flatMap { _.tile.bands } }
          )
        }

    ContextRDD(tiledRDD, layerMetadata)
  }

  override def readTileLayer(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent = null,
                             zoom: Int = Int.MaxValue, sc: SparkContext): TileLayerRDD[SpaceTimeKey] =
    readMultibandTileLayer(from, to, boundingBox, zoom, sc).withContext(_.mapValues(_.band(0))) // TODO: clean up

  override def readMetadata(zoom: Int = Int.MaxValue, sc: SparkContext): TileLayerMetadata[SpaceTimeKey] = {
    val datedRasterSources = queryAll()

    val (minDate, _) = datedRasterSources.head
    val (maxDate, newestRasterSource) = datedRasterSources.last

    DatacubeSupport.layerMetadata(ProjectedExtent(newestRasterSource.extent,newestRasterSource.crs),minDate,maxDate,zoom min maxZoom,newestRasterSource.cellType,layoutScheme,newestRasterSource.cellSize)

  }

  override def collectMetadata(sc: SparkContext): (ProjectedExtent, Array[ZonedDateTime]) = loadMetadata(sc).get

  override def loadMetadata(sc: SparkContext): Option[(ProjectedExtent, Array[ZonedDateTime])] = {
    val datedRasterSources = queryAll()

    datedRasterSources
      .lastOption // intentional: 2014 has empty NetCDFs
      .map { case (_, rasterSource) =>
        val dates = datedRasterSources.map { case (date, _) => date }
        (ProjectedExtent(rasterSource.extent, rasterSource.crs), dates)
      }
  }
}
