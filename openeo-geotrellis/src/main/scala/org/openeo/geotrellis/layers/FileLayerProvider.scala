package org.openeo.geotrellis.layers

import _root_.io.opentelemetry.api._
import cats.data.NonEmptyList
import com.azavea.gdal.GDALWarp
import com.github.benmanes.caffeine.cache.{CacheLoader, Caffeine}
import geotrellis.layer._
import geotrellis.proj4.{CRS, LatLng, WebMercator}
import geotrellis.raster.ResampleMethods.NearestNeighbor
import geotrellis.raster.{CellSize, CellType, ConvertTargetCellType, FloatConstantNoDataCellType, GridExtent, MultibandTile, RasterExtent, RasterRegion, RasterSource, ShortConstantNoDataCellType, SourceName, SourcePath, TargetCellType, UByteUserDefinedNoDataCellType, UShortConstantNoDataCellType}
import geotrellis.spark._
import geotrellis.spark.clip.ClipToGrid
import geotrellis.spark.clip.ClipToGrid.clipFeatureToExtent
import geotrellis.spark.join.VectorJoin
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.vector
import geotrellis.vector.Extent.toPolygon
import geotrellis.vector._
import org.apache.spark.rdd.RDD
import org.apache.spark.util.SizeEstimator
import org.apache.spark.{HashPartitioner, Partitioner, SparkContext}
import org.locationtech.jts.geom.Geometry
import org.openeo.geotrellis.OpenEOProcessScriptBuilder.AnyProcess
import org.openeo.geotrellis._
import org.openeo.geotrellis.file.{AbstractPyramidFactory, FixedFeaturesOpenSearchClient}
import org.openeo.geotrellis.layers.provider._
import org.openeo.geotrellis.layers.raster_source.{BandSelectionRasterSource, IndexedRasterSource, NoDataRasterSource, ValueOffsetRasterSource}
import org.openeo.geotrelliscommon.DatacubeSupport.prepareMask
import org.openeo.geotrelliscommon.{BatchJobMetadataTracker, ByTileSpacetimePartitioner, CloudFilterStrategy, ConfigurableSpatialPartitioner, DataCubeParameters, DatacubeSupport, SCLConvolutionFilterStrategy, SpaceTimeByMonthPartitioner, SparseSpaceTimePartitioner, autoUtmEpsg}
import org.openeo.opensearch.OpenSearchClient
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}
import org.slf4j.{Logger, LoggerFactory}

import java.io.{IOException, Serializable}
import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.time._
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.util.Try
import scala.util.matching.Regex

/**
 * This class fixes a bug in the original LayoutTileSource
 */
private class LayoutTileSourceFixed[K: SpatialComponent](
                                                          override val source: RasterSource,
                                                          override val layout: LayoutDefinition,
                                                          override val tileKeyTransform: SpatialKey => K
                                                        ) extends LayoutTileSource[K](source, layout, tileKeyTransform) with Serializable {

  override def sourceColOffset: Long = ((source.extent.xmin - layout.extent.xmin) / layout.cellwidth).round

  override def sourceRowOffset: Long = ((layout.extent.ymax - source.extent.ymax) / layout.cellheight).round

}

final case class RasterRegionContext(
  requiredKeys: RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])],
  regions: RDD[(SpaceTimeKey, (RasterRegion, SourceName))],
  metadata: TileLayerMetadata[SpaceTimeKey],
  maskStrategy: Option[CloudFilterStrategy],
  partitioner: Option[SpacePartitioner[SpaceTimeKey]],
  sources: Seq[(RasterSource, Feature)],
  // keys that were dropped by a masking cube but should be retained as nodata tiles (retainNoDataTiles)
  maskedOutKeys: Option[RDD[SpaceTimeKey]] = None
) {
  def unpersist(): Unit = {
    requiredKeys.unpersist(false)
    maskedOutKeys.foreach(_.unpersist(false))
  }

  // Py4J-friendly getters.
  def hasMaskStrategy: Boolean = maskStrategy.isDefined
  def getMaskStrategy: CloudFilterStrategy = maskStrategy.orNull
  def hasPartitioner: Boolean = partitioner.isDefined
  def getPartitioner: SpacePartitioner[SpaceTimeKey] = partitioner.orNull
  def getSourcesAsJavaList: java.util.List[(RasterSource, Feature)] = {
    sources.asJava
  }
}


object FileLayerProvider {

  private def nextPowerOfTwo(n: Int): Int =
    if (n <= 0) 1
    else 1 << (32 - Integer.numberOfLeadingZeros(n - 1))

  private[geotrellis] def selectLayoutScheme(
    layoutScheme: LayoutScheme,
    extent: ProjectedExtent,
    maxSpatialResolution: CellSize,
    multiplePolygons: Boolean,
    datacubeParams: Option[DataCubeParameters],
    experimental: Boolean,
  ): LayoutScheme =
    layoutScheme match {
      case _: FloatingLayoutScheme =>
        if (extent.extent.width <= maxSpatialResolution.width || extent.extent.height <= maxSpatialResolution.height) {
          FloatingLayoutScheme(32)
        } else {
          val rasterExtent = RasterExtent(
            datacubeParams.flatMap(_.globalExtent).map(_.reproject(extent.crs)).getOrElse(extent.extent),
            maxSpatialResolution,
          )
          val minTiles = math.min(math.floor(rasterExtent.rows / 256), math.floor(rasterExtent.cols / 256)).toInt
          val tileSize: Int = datacubeParams.map(_.tileSize).filter(_ != 256).getOrElse {
            if (rasterExtent.cols < 256 && rasterExtent.rows < 256) {
              math.max(16, math.max(nextPowerOfTwo(rasterExtent.cols), nextPowerOfTwo(rasterExtent.rows)))
            } else if (experimental && !multiplePolygons && minTiles >= 8) {
              1024
            } else if (!multiplePolygons && minTiles >= 2) {
              512
            } else {
              256
            }
          }
          FloatingLayoutScheme(tileSize)
        }
      case _ => layoutScheme
    }

  private[geotrellis] def refineFeatureGeometry(f: Feature): Feature = {
      f.geometry match {
        case None => f
        case Some(geom) =>
          val originalPp = ProjectedPolygons(geom, LatLng)
          var pp = originalPp
          val fileIdPattern: Regex = "^.*_(\\d\\d)[^\\d]+_[^_]+_[^_]+$".r
          val utmEpsgZone = (code: Int) => if ((code >= 32601 && code <= 32660) || (code >= 32701 && code <= 32760)) Some(f"${code % 100}%02d") else None
          // Prefer the CRS provided by the feature, fall back to guessing the UTM zone from the id.
          val crsAndZone: Option[(CRS, Option[String])] = f.crs.map(c => (c, c.epsgCode.flatMap(utmEpsgZone)))
            .orElse(f.id match {
              case fileIdPattern(zone) =>
                Try(CRS.fromName("EPSG:326" + zone)).toOption.map(c => (c, Some(zone)))
              case _ =>
                logger.debug(s"${f.id} has no CRS and does not match UTM zone regex")
                None
            })
          crsAndZone.foreach { case (crs, zone) =>
            // The geom in the catalog does not take into account curvature.
            // Doing a basic projection and a refined projection back fixes this.
            def refine(start: ProjectedPolygons): ProjectedPolygons = start
              .safeReproject(LatLng, refine = true)
              .splitPolygonsOnWrapPoint()

            pp = try {
              refine(originalPp.safeReproject(crs, refine = false))
            } catch {
              case e: Exception =>
                logger.warn(s"Soft error: could not refine geometry of feature ${f.id}, trying raster extent: ${e.getMessage}", e)
                // Fall back to the raster extent as an exact bounding box in the feature CRS.
                try {
                  f.rasterExtent match {
                    case Some(re) => refine(ProjectedPolygons(re.toPolygon(), crs))
                    case None => originalPp
                  }
                } catch {
                  case e2: Exception =>
                    logger.warn(s"Soft error: could not refine raster extent of feature ${f.id}, continuing with original lat/lon geometry: ${e2.getMessage}", e2)
                    originalPp
                }
            }

            var ps = pp.getFlatMultiPolygon.polygons
            // TODO: the antimeridian workaround below is UTM specific; find a more future proof way that also works for other CRSs
            // This collection has huge chunks of nodata in tiles around the antimeridian, causing artifacts.
            // Remove the polygons that cross the line to mitigate this
            if (zone.contains("60")) ps = ps.filter(p => p.getCoordinate.x > 0)
            if (zone.contains("01")) ps = ps.filter(p => p.getCoordinate.x < 0)
            pp = ProjectedPolygons(MultiPolygon(ps), LatLng)
          }
          f.copy(geometry = Some(pp.getFlatMultiPolygon))
      }
  }


  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[FileLayerProvider])


  private lazy val openTelemetry: OpenTelemetry = GlobalOpenTelemetry.get()
  private[layers] lazy val megapixelMeter = openTelemetry.meterBuilder("openeo.otel.scala").build().counterBuilder("openeo_load_megapixel").ofDoubles().build()
  private[layers] lazy val megapixelPerSecondMeter = openTelemetry.meterBuilder("openeo.otel.scala").build().gaugeBuilder("openeo_load_megapixel_per_second").build()

  private val rasterSourceProviderChain: Seq[RasterSourceProvider] = {
    import java.util.ServiceLoader
    import scala.jdk.CollectionConverters._
    val discovered = ServiceLoader.load(classOf[RasterSourceProvider]).asScala.toSeq
    List(SyntheticDataRasterSourceProvider, SentinelXmlMetadataRasterSourceProvider) ++
      discovered ++
      List(ZarrRasterSourceProvider, HDFRasterSourceProvider, NetCDFRasterSourceProvider, JPEGRasterSourceProvider, DefaultRasterSourceProvider)
  }

  {
    try {
      val gdaldatasetcachesize = Integer.valueOf(System.getenv().getOrDefault("GDAL_DATASET_CACHE_SIZE", "32"))
      GDALWarp.init(gdaldatasetcachesize)
      logger.debug(s"Initialized GDAL ${GDALWarp.get_version_info("VERSION_NUM")}")
    } catch {
      case e: java.lang.UnsatisfiedLinkError =>
        // Error message probably looks like this:
        // "java.lang.UnsatisfiedLinkError: C:\Users\...\gdalwarp_bindings.dll: Can't find dependent libraries"
        // Ignore GDAL init error so that tests that don't require it will be ok.
        // Tests that require it will still crash when it is not installed.
        logger.warn("GDAL library not found: " + e.getMessage)
    }
  }

  def vsis3ToS3(path: String): String = {
    val vsis3Prefix = "/vsis3/eodata/"
    if (path.toLowerCase().startsWith(vsis3Prefix)) {
      "S3://eodata/" + path.substring(vsis3Prefix.length)
    } else {
      path
    }
  }

  // important: make sure to implement object equality for CacheKey's members
  private case class CacheKey(openSearch: OpenSearchClient, openSearchCollectionId: String, rootPath: Path,
                              pathDateExtractor: PathDateExtractor)

  /** All-metadata requests can have no source grid; prefer the item grid and otherwise use the target layout. */
  private[layers] def metadataFallbackGrid(featureGrid: Option[GridExtent[Long]],
                                            targetGrid: => GridExtent[Long]): GridExtent[Long] =
    featureGrid.getOrElse(targetGrid)

  def apply(openSearch: OpenSearchClient, openSearchCollectionId: String, openSearchLinkTitles: NonEmptyList[String], rootPath: String,
            maxSpatialResolution: CellSize, pathDateExtractor: PathDateExtractor, attributeValues: Map[String, Any] = Map(), layoutScheme: LayoutScheme = ZoomedLayoutScheme(WebMercator, 256),
            bandIndices: Seq[Int] = Seq(), correlationId: String = "", experimental: Boolean = false,
            maxSoftErrorsRatio: Double = 0.0): FileLayerProvider = new FileLayerProvider(
    openSearch, openSearchCollectionId, NonEmptyList.fromListUnsafe(openSearchLinkTitles.filterNot(s => s.equalsIgnoreCase("prob_class_25"))), rootPath, maxSpatialResolution, pathDateExtractor,
    attributeValues, layoutScheme, bandIndices /*0Seq(0,1,2,3,4,5,6)*/, correlationId, experimental, maxSoftErrorsRatio,
    disambiguateConstructors = null
  )

  private def fetchExtentFromOpenSearch(openSearch: OpenSearchClient, collectionId: String): ProjectedExtent = {
    val collection = openSearch.getCollections()
      .find(_.id == collectionId)
      .getOrElse(throw new IllegalArgumentException(s"unknown OpenSearch collection $collectionId"))

    ProjectedExtent(collection.bbox.reproject(LatLng, WebMercator), WebMercator)
  }


  private def checkLatLon(extent: Extent): Boolean = {
    if (extent.xmin < -360 || extent.xmax > 360 || extent.ymin < -92 || extent.ymax > 92) {
      false
    } else {
      true
    }
  }

  /**
   * TODO: use generics to have one function for SpatialKey and SpacetimeKey
   * @param datacubeParams
   * @param requiredSpacetimeKeys
   * @param metadata
   * @return
   */
  def applySpaceTimeMask(datacubeParams: Option[DataCubeParameters], requiredSpacetimeKeys: RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])], metadata: TileLayerMetadata[SpaceTimeKey]): RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])] =
    applySpaceTimeMaskWithMaskedOutKeys(datacubeParams, requiredSpacetimeKeys, metadata)._1

  /**
   * Like applySpaceTimeMask, but if retainNoDataTiles is enabled, also returns the keys that were removed because
   * they are fully masked (or have no mask), so that they can be added back as nodata tiles.
   */
  private[layers] def applySpaceTimeMaskWithMaskedOutKeys(datacubeParams: Option[DataCubeParameters], requiredSpacetimeKeys: RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])], metadata: TileLayerMetadata[SpaceTimeKey]): (RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])], Option[RDD[SpaceTimeKey]]) = {
    datacubeParams match {
      case Some(params) =>
        params.maskingCube match {
          case Some(theMaskRaw: RDD[_] with Metadata[_]) =>
            requiredSpacetimeKeys.sparkContext.setCallSite("load_collection: filter mask keys")
            val theMask = theMaskRaw.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]]
            if (theMask.metadata.bounds.get._1.isInstanceOf[SpaceTimeKey]) {

              //TODO: this partioner is none most of the time
              // Perhaps try using the partitioner from the mask, but only valid after reprojection
              val partitioner = requiredSpacetimeKeys.partitioner
              // filtered mask to tiles with at least one valid pixel, remove others, so need to perform inner join
              val filtered = prepareMask(theMask, metadata, partitioner)

              if (logger.isDebugEnabled) {
                // the number of jobs/stages effectively depends on whether logging is correctly configured
                logger.debug(s"SpacetimeMask mask reduces the input to: ${filtered.countApproxDistinct()} keys.")
              }

              params.maskingCube = Some(filtered)
              val result = requiredSpacetimeKeys.join(filtered).map { case (key, (feature, _)) => (key, feature) }
              val maskedOutKeys =
                if (params.retainNoDataTiles) {
                  val validMaskKeys = filtered.mapValues(_ => ())
                  Some(requiredSpacetimeKeys.keys.distinct().map((_, ())).subtractByKey(validMaskKeys).keys)
                } else None
              requiredSpacetimeKeys.sparkContext.clearCallSite()
              return (result, maskedOutKeys)
            }
          case Some(_) =>
            requiredSpacetimeKeys.sparkContext.setCallSite("load_collection: filter mask keys")
          case None =>
        }
      case None =>
    }
    (requiredSpacetimeKeys, None)
  }

  private[layers] def addNoDataTiles(cube: MultibandTileLayerRDD[SpaceTimeKey], keys: RDD[SpaceTimeKey], bandCount: Int): MultibandTileLayerRDD[SpaceTimeKey] = {
    val metadata = cube.metadata
    val (cols, rows, cellType) = (metadata.tileCols, metadata.tileRows, metadata.cellType)
    val noDataTiles: RDD[(SpaceTimeKey, MultibandTile)] = keys.map(key => (key, new EmptyMultibandTile(cols, rows, cellType, bandCount)))
    // partitioning both sides identically preserves the partitioner of the union
    val partitioner = cube.partitioner.getOrElse(SpacePartitioner(metadata.bounds))
    val partitionedCube = if (cube.partitioner.isDefined) cube else cube.partitionBy(partitioner)
    val result = ContextRDD(partitionedCube.union(noDataTiles.partitionBy(partitioner)), metadata)
    result.name = cube.name
    result
  }

  def applySpatialMask[M](datacubeParams: Option[DataCubeParameters], requiredSpatialKeys: RDD[(SpatialKey, M)], metadata: TileLayerMetadata[SpaceTimeKey])(implicit vt: ClassTag[M]): RDD[(SpatialKey, M)] = {
    datacubeParams.flatMap(_.maskingCube) match {
      case Some(theSpatialMaskRaw: RDD[_] with Metadata[_]) =>
        val theSpatialMask = theSpatialMaskRaw.asInstanceOf[MultibandTileLayerRDD[SpatialKey]]
        if (theSpatialMask.metadata.bounds.get._1.isInstanceOf[SpatialKey]) {
          val filtered = theSpatialMask.withContext {
            _.filter(_._2.band(0).toArray().exists(pixel => pixel == 0)).distinct()
          }
          val maskSpatialKeys =
            if (theSpatialMask.metadata.crs.equals(metadata.crs) && theSpatialMask.metadata.layout.equals(metadata.layout)) {
              filtered
            } else {
              logger.debug(s"mask: automatically resampling mask to match datacube: ${theSpatialMask.metadata}")
              filtered.reproject(metadata.crs, metadata.layout, 16, requiredSpatialKeys.partitioner)._2
            }
          if (logger.isDebugEnabled) {
            logger.debug(s"Spatial mask reduces the input to: ${maskSpatialKeys.countApproxDistinct()} keys.")
          }
          return requiredSpatialKeys.join(maskSpatialKeys).map { case (key, (value, _)) => (key, value) }
        }
      case _ =>
    }
    return requiredSpatialKeys
  }

  def convertNetcdfLinksToGDALFormat(link: Link, bandName: String, bandIndex: Int) = {
    // 1 netCDF asset can contain n bands, but a GDALRasterSource can only handle 1 band/wants the
    //  band embedded in the path: NETCDF:$href:$bandName
    if ((link.href.toString contains ".nc") && !link.href.toString.startsWith("NETCDF:")) {
      val netCdfDataset = {
        if(link.href.getScheme == "file") {
          s"NETCDF:${link.href.getPath}:$bandName"
        }else{
          //note that /vsicurl/ is added for http urls later on, perhaps this can also happen here?
          s"NETCDF:${link.href}:$bandName"
        }
      }
      val netCdfDatasetBandIndex = 0
      Some((link.copy(href = URI.create(netCdfDataset)), netCdfDatasetBandIndex, bandName))
    } else if ((link.href.toString contains ".hdf") && !link.href.toString.startsWith("HDF4:")) {
      Some((link, 0, bandName))
    } else Some((link, bandIndex, bandName))
  }

  def createPartitioner(datacubeParams: Option[DataCubeParameters], requiredSpatialKeys: RDD[(SpatialKey, Iterable[Geometry])], filteredSources: RDD[LayoutTileSource[SpaceTimeKey]], metadata: TileLayerMetadata[SpaceTimeKey], bandCount: Int = 6): Some[SpacePartitioner[SpaceTimeKey]] = {
    val requiredSpacetimeKeys: RDD[SpaceTimeKey] = filteredSources.flatMap(_.keys).map {
      key => (key.spatialKey, key)
    }.rightOuterJoin(requiredSpatialKeys).flatMap { case (_, (maybeSpaceTimeKey, _)) => maybeSpaceTimeKey }
    DatacubeSupport.createPartitioner(datacubeParams, requiredSpacetimeKeys, metadata, bandCount = bandCount)
  }


  private val PIXEL_COUNTER = "InputPixels"

  /**
   * use static function for rdd construction to try and reduce task deserialization time
   * @param sc
   * @param keys
   * @return
   */
  private def keysRDD(sc: SparkContext, keys: Set[SpatialKey]): RDD[(SpatialKey, Iterable[Geometry])] = {
    sc.parallelize(keys.toSeq, 1).map((_, null))
  }

  private def featuresRDD(geometricFeatures: Seq[vector.Feature[Geometry, (RasterSource, Feature)]], metadata: TileLayerMetadata[SpaceTimeKey], targetCRS: CRS,  maybeKeys: Option[RDD[(SpatialKey, Iterable[Geometry])]], sc: SparkContext, datacubeParams: Option[DataCubeParameters]) = {
    val cubeExtent = metadata.extent

    val inputNumberOfPartitions = if(maybeKeys.isDefined) {
      //spatial keys are already known and will determine partitioning?
      10//Quickwin: better heuristic to reduce task count in typical spark job??
    }else{
      //cliptogrid generates a lot of keys, so requires more memory
      math.max(1, geometricFeatures.size)
    }

    val clippedFeatures: RDD[vector.Feature[Geometry, (RasterSource, Feature)]] = sc.parallelize(geometricFeatures, inputNumberOfPartitions)
      .flatMap { case vector.Feature(productGeometry, data @ (_, feature)) =>
        val productCRSOrDefault = feature.crs.getOrElse(targetCRS)
        val intersection =
          try {
            val intersection = if (datacubeParams.getOrElse(new DataCubeParameters).useNewFeatureExtentIntersection2) {
              val productGeometryProjected = ProjectedPolygons(productGeometry, LatLng).safeReproject(productCRSOrDefault, refine = true)

              val cubeExtentCrs = ProjectedExtent(cubeExtent, targetCRS)
              val cubeExtentPolygon = safeReprojectToPolygon(cubeExtentCrs, productCRSOrDefault)

              productGeometryProjected.getFlatMultiPolygon.intersection(cubeExtentPolygon.getFlatMultiPolygon)
            } else {
              productGeometry.reproject(LatLng, productCRSOrDefault).intersection(cubeExtent.reprojectAsPolygon(targetCRS, productCRSOrDefault, 0.01))
            }

            if (intersection.isValid && intersection.getArea > 0.0)
              Some(intersection.reproject(productCRSOrDefault, targetCRS))
            else {
              // consider rasterExtent as a better representation of an item's geometry in its native CRS
              (feature.rasterExtent, feature.crs) match {
                case (Some(rasterExtent), Some(crs)) if crs == targetCRS =>
                  val intersection = rasterExtent.toPolygon() intersection cubeExtent.toPolygon()
                  if (intersection.isValid && intersection.getArea > 0.0) Some(intersection)
                  else None
                case _ => None
              }
            }
          } catch {
            case e: Exception => logger.warn("Exception while determining intersection.", e); None
          }

        intersection.map(vector.Feature(_, data))
      }

    maybeKeys match {
      case Some(keysRdd) =>
        val transform = metadata.mapTransform
        val geometryToKey: RDD[vector.Feature[Polygon, SpatialKey]] = keysRdd.keys.map(k => {
          vector.Feature(transform.apply(k).toPolygon(), k)
        })

        implicit val theContext: SparkContext = sc
        val joined: RDD[(vector.Feature[Geometry, (RasterSource, Feature)], vector.Feature[Polygon, SpatialKey])] = VectorJoin(clippedFeatures, geometryToKey, (a, b) => { a.intersects(b) })
        joined.map { case (feature, keyFeature) => (keyFeature.data, feature) }

      case None =>
      val metadataCubePartitioner = SpacePartitioner(metadata.bounds.get.toSpatial)(implicitly,implicitly,new ConfigurableSpatialPartitioner(3))
      val clippingFunction: (Extent, vector.Feature[Geometry, (RasterSource, Feature)], ClipToGrid.Predicates) => Option[vector.Feature[Geometry, (RasterSource, Feature)]] = (e, f, p) => {
        try {
          val option: Option[vector.Feature[Geometry, (RasterSource, Feature)]] = clipFeatureToExtent[Geometry, (RasterSource, Feature)](e, f, p)
          option
        } catch {
          case ex: Exception => throw new IOException(s"load_collection/load_stac: internal error while clipping input geometry ${f.geom} to extent ${e}. Original message: ${ex.getMessage} ", ex)
        }
      }
      val clipped: RDD[(SpatialKey, vector.Feature[Geometry, (RasterSource, Feature)])] = ClipToGrid.apply[Geometry, (RasterSource, Feature)](rdd = clippedFeatures, layout = metadata.layout, clipFeature = clippingFunction)
      clipped.partitionBy(metadataCubePartitioner)
    }

  }

  private val metadataCache =
    Caffeine.newBuilder()
      .refreshAfterWrite(15, TimeUnit.MINUTES)
      .build(new CacheLoader[CacheKey, Option[(ProjectedExtent, Array[ZonedDateTime])]] {
        override def load(key: CacheKey): Option[(ProjectedExtent, Array[ZonedDateTime])] = {
          val bbox = fetchExtentFromOpenSearch(key.openSearch, key.openSearchCollectionId)
          val dates = key.pathDateExtractor.extractDates(key.rootPath)

          Some(bbox, dates)
        }
      })

  def fixIt(openSearch: OpenSearchClient): OpenSearchClient = {
    openSearch match {
      case client: FixedFeaturesOpenSearchClient =>
        val features = client.getProducts(null, null, null)
        if (features.size < 2) {
          openSearch
        } else {
          openSearch
        }
      case _ =>
        openSearch
    }
  }

}

class FileLayerProvider private(openSearch: OpenSearchClient, openSearchCollectionId: String, openSearchLinkTitles: NonEmptyList[String], rootPath: String,
                        maxSpatialResolution: CellSize, pathDateExtractor: PathDateExtractor, attributeValues: Map[String, Any], layoutScheme: LayoutScheme,
                        bandIndices: Seq[Int], correlationId: String, experimental: Boolean,
                        maxSoftErrorsRatio: Double, disambiguateConstructors: Null) extends LayerProvider { // workaround for: constructors have the same type after erasure

  import DatacubeSupport._
  import FileLayerProvider._

  @deprecated("call a constructor/factory method with flattened bandIndices instead of nested bandIds")
  // TODO: remove this eventually (e.g. after updating geotrellistimeseries)
  def this(openSearch: OpenSearchClient, openSearchCollectionId: String, openSearchLinkTitles: NonEmptyList[String], rootPath: String,
           maxSpatialResolution: CellSize, pathDateExtractor: PathDateExtractor, attributeValues: Map[String, Any] = Map(), layoutScheme: LayoutScheme = ZoomedLayoutScheme(WebMercator, 256),
           bandIds: Seq[Seq[Int]] = Seq(), correlationId: String = "", experimental: Boolean = false,
           maxSoftErrorsRatio: Double = 0.0) = this(openSearch, openSearchCollectionId,
           openSearchLinkTitles = NonEmptyList.fromListUnsafe(for {
             (title, bandIndices) <- openSearchLinkTitles.toList.zipAll(bandIds, thisElem = "", thatElem = Seq(0))
             _ <- bandIndices
           } yield title),
           rootPath, maxSpatialResolution, pathDateExtractor, attributeValues, layoutScheme,
           bandIndices = bandIds.flatten,
           correlationId, experimental,
           maxSoftErrorsRatio, disambiguateConstructors = null)

  assert(bandIndices.isEmpty || bandIndices.size == openSearchLinkTitles.size)

  if(experimental) {
    logger.warn("Experimental features enabled for: " + openSearchCollectionId)
  }

  private val _rootPath = if(rootPath != null) Paths.get(rootPath) else null
  private val fromLoadStac = openSearch.isInstanceOf[FixedFeaturesOpenSearchClient]
  private val softErrors = maxSoftErrorsRatio > 0.0

  private val openSearchLinkTitlesWithBandId: Seq[(String, Int)] = {
    if (fromLoadStac) {
      val features: Seq[Feature] = openSearch.asInstanceOf[FixedFeaturesOpenSearchClient].asInstanceOf[FixedFeaturesOpenSearchClient].getProducts(null, null, null)
      if (features.isEmpty) {
        throw new IllegalArgumentException(s"No features found for collection $openSearchCollectionId, cannot determine band indices for link titles.")
      }
      // dummy link to access the link parsing logic in the raster source providers
      val bandNameWithIdList: Seq[(String, Int)] = openSearchLinkTitles.map(bandName =>
        (bandName, features.flatMap(f => f.links).find(_.bandNames.getOrElse(Seq()).contains(bandName)).getOrElse(new Link(new URI(""), Some(""), Some(""), Some(Seq()))).bandNames.get.indexOf(bandName))
        ).toList
      bandNameWithIdList
    } else
      if (bandIndices.nonEmpty) {
      //case 1: PROBA-V, geotiff file containing multiple bands, bandids parameter is used to indicate which bands to load
      openSearchLinkTitles.toList zip bandIndices
    } else {
      //case 2: Sentinel-2 angle metadata: band number is encoded in the oscars link title directly, maybe proba could use this system as well...
      openSearchLinkTitles
        .map { title =>
          val Array(t, bandIndex @ _*) = title.split("##")
          (t, if (bandIndex.nonEmpty) bandIndex.head.toInt else 0)
        }
        .toList
    }
  }

  val maxZoom: Int = layoutScheme match {
    case z: ZoomedLayoutScheme => z.zoom(0, 0, maxSpatialResolution)
    case _ => 14
  }

  def determineCelltype(overlappingRasterSources: Seq[(RasterSource, Feature)]): CellType = {
    val (arbitraryRasterSource, _) = overlappingRasterSources.head
    try {
      val commonCellType = arbitraryRasterSource.cellType

      logger.debug(s"Determined common cell type of rasterSources is $commonCellType.")
      // overlapping tiles can only be merged if they have a NODATA value
      GeneralUtils.widenedCellTypeWithNoData(commonCellType)
    } catch {
      case e: Exception => {
        // Geotrellis GDALException errors are not descriptive enough. Attempt to add some more useful information.
        var fileExistsMessage = ""
        try {
          val path = Paths.get(arbitraryRasterSource.name match {
            case p: SourcePath => {
              if (p.value.startsWith("NETCDF:")) {
                // Netcdf files can specify a variable using NETCDF:/file/path:variablename
                p.value.replace("NETCDF:", "").split(":").head
              } else {
                p.value
              }
            }
            case _ => "Path could not be determined"
          })
          fileExistsMessage = s"File ${if (Files.exists(path)) "exists" else "does not exist"}: $path."
        } catch {
          case e2: Exception => {
            fileExistsMessage = s"Exception while trying to determine if RasterSource path exists: ${e2.getMessage}."
          }
        }
        throw new IOException(s"Exception while reading RasterSource ${arbitraryRasterSource.name} in collection $openSearchCollectionId. Detailed message: ${e.getMessage}. $fileExistsMessage", e)
      }
    }
  }

  def readKeysToRasterSources(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent, polygons: Array[MultiPolygon], polygons_crs: CRS, zoom: Int, sc: SparkContext, datacubeParams : Option[DataCubeParameters]): (RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])], TileLayerMetadata[SpaceTimeKey], Option[CloudFilterStrategy], Seq[(RasterSource, Feature)]) = {
    val (requiredSpacetimeKeys, metadata, maskStrategy, sources, _) =
      readKeysToRasterSourcesWithMaskedOutKeys(from, to, boundingBox, polygons, polygons_crs, zoom, sc, datacubeParams)
    (requiredSpacetimeKeys, metadata, maskStrategy, sources)
  }

  private def readKeysToRasterSourcesWithMaskedOutKeys(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent, polygons: Array[MultiPolygon], polygons_crs: CRS, zoom: Int, sc: SparkContext, datacubeParams : Option[DataCubeParameters]): (RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])], TileLayerMetadata[SpaceTimeKey], Option[CloudFilterStrategy], Seq[(RasterSource, Feature)], Option[RDD[SpaceTimeKey]]) = {
    val multiple_polygons_flag = polygons.length > 1

    val buffer = math.max(datacubeParams.map(_.pixelBufferX).getOrElse(0.0), datacubeParams.map(_.pixelBufferY).getOrElse(0.0))
    val bufferedPolygons: Array[MultiPolygon]=
      if(buffer >0) {
        AbstractPyramidFactory.preparePolygons(polygons, polygons_crs, sc,bufferSize = buffer * maxSpatialResolution.resolution)
      }else{
        polygons
      }

    val fullBBox = ProjectedExtent(bufferedPolygons.toSeq.extent,polygons_crs)
    val selectedLayoutScheme: LayoutScheme = selectLayoutScheme(fullBBox, multiple_polygons_flag, datacubeParams)
    val worldLayout: LayoutDefinition = DatacubeSupport.getLayout(selectedLayoutScheme, fullBBox, zoom min maxZoom, maxSpatialResolution, globalBounds = datacubeParams.flatMap(_.globalExtent), multiple_polygons_flag = multiple_polygons_flag)
    val reprojectedBoundingBox: ProjectedExtent = DatacubeSupport.targetBoundingBox(fullBBox, layoutScheme)
    val alignedExtent = worldLayout.createAlignedRasterExtent(reprojectedBoundingBox.extent)


    logger.info(s"Loading ${openSearchCollectionId} with params ${datacubeParams.getOrElse(new DataCubeParameters)} and bands ${openSearchLinkTitles.toList.mkString(";")} initial layout: ${worldLayout}")

    var overlappingRasterSources: Seq[(RasterSource, Feature)] = loadRasterSourceRDD(ProjectedExtent(alignedExtent.extent,reprojectedBoundingBox.crs), from, to, zoom, datacubeParams, Some(worldLayout.cellSize))

    val dates = overlappingRasterSources.map(_._2.nominalDate.toLocalDate.atStartOfDay(ZoneId.of("UTC"))).distinct

    //Feature objects will be part of RDD, remove potentially large metadata that is no longer needed beyond this point
    //Certain STAC items can have large number of links!
    overlappingRasterSources = overlappingRasterSources.map(source_feature => (source_feature._1,source_feature._2.copy(links = Array.empty, generalProperties = null)))

    val commonCellType: CellType = determineCelltype(overlappingRasterSources)

    var metadata: TileLayerMetadata[SpaceTimeKey] = tileLayerMetadata(worldLayout, reprojectedBoundingBox, dates.minBy(_.toEpochSecond), dates.maxBy(_.toEpochSecond), commonCellType)
    val spatialBounds = metadata.bounds.get.toSpatial
    val maxSpatialKeyCount = (spatialBounds.maxKey.col - spatialBounds.minKey.col + 1) * (spatialBounds.maxKey.row - spatialBounds.minKey.row + 1)
    val targetCRS = metadata.crs
    val isUTM = targetCRS.proj4jCrs.getProjection.getName == "utm"

    // Handle maskingStrategyParameters.
    val maskStrategy: Option[CloudFilterStrategy] = datacubeParams.map(_.maskingStrategyParameters).filter(_ != null).flatMap { maskParams =>
      val maskMethod = maskParams.getOrDefault("method", "").toString
      if (maskMethod == "mask_scl_dilation") {
        openSearchLinkTitles.zipWithIndex.find {
          case (linkTitle, _) => linkTitle.contains("SCENECLASSIFICATION") || linkTitle.contains("SCL")
        }.map { case (_, sclBandIndex) => new SCLConvolutionFilterStrategy(sclBandIndex, maskParams) }
      } else None
    }

    sc.setCallSite(s"load_collection: $openSearchCollectionId resolution $maxSpatialResolution construct input product metadata" )

    val requiredSpatialKeys: RDD[(SpatialKey, Iterable[Geometry])] =
      if(maxSpatialKeyCount<=2 && bufferedPolygons.length==1) {
        //reduce complexity for small (synchronous) requests
        val keys = metadata.keysForGeometry(toPolygon(metadata.extent))
        keysRDD(sc, keys)
      }else{
        val polygonsRDD = sc.parallelize(bufferedPolygons.toIndexedSeq, math.max(1, bufferedPolygons.length / 2)).map {
          _.reproject(polygons_crs, targetCRS)
        }

        val clipped: RDD[(SpatialKey, Geometry)] = clipToGridWithErrorHandling(polygonsRDD, metadata)

        val spatialKeyCount: Long =
          if (polygons.length == 1) {
            //special case for single bbox request
            maxSpatialKeyCount
          } else {
            clipped.map(_._1).countApproxDistinct()
          }
        logger.info(s"Datacube requires approximately ${spatialKeyCount} spatial keys.")

        var retiledMetadata: Option[TileLayerMetadata[SpaceTimeKey]] = Some(metadata)
        var currentSpatialKeyCount = spatialKeyCount
        var currentClipped = clipped

        do {
          retiledMetadata = DatacubeSupport.optimizeChunkSize(retiledMetadata.get, bufferedPolygons, datacubeParams, currentSpatialKeyCount)
          if (retiledMetadata.isDefined) {
            metadata = retiledMetadata.get
            currentClipped = clipToGridWithErrorHandling(polygonsRDD, retiledMetadata.get)
            // the key count is only taken into account by optimizeChunkSize for multiple polygons; avoid a Spark job otherwise
            currentSpatialKeyCount =
              if (bufferedPolygons.length > 1) currentClipped.map(_._1).countApproxDistinct()
              else currentSpatialKeyCount
          }
        }
        while (retiledMetadata.isDefined)

        val finalSpatialBounds = metadata.bounds.get.toSpatial
        val finalMaxSpatialKeyCount = (finalSpatialBounds.maxKey.col - finalSpatialBounds.minKey.col + 1).toLong * (finalSpatialBounds.maxKey.row - finalSpatialBounds.minKey.row + 1)
        val finalSpatialKeyCount: Long =
          if (bufferedPolygons.length > 1) currentSpatialKeyCount
          else spatialKeyCount * finalMaxSpatialKeyCount / maxSpatialKeyCount

        val metadataCubePartitioner: Partitioner = {
          if(finalSpatialKeyCount.floatValue() / finalMaxSpatialKeyCount.floatValue() < 0.5) {
            // here we attempt to avoid creating a partitioner with a large amount of empty partitions, in case we are
            // processing a low number of spatial keys. This can happen with sparse data loading.
            new HashPartitioner(math.max((finalSpatialKeyCount / 100).intValue(),1))
          }else{

            /**
             * Max size of metadata partition depends on the number of items returned by the catalog.
             * Too many partitions requires extra executors, often at the very beginning of a job, so we try to limit this.
             * We use the number of dates as a proxy for the max number of items intersecting a given spatial key.
             * For cases like Sentinel-2, we can however have  items intersecting at a given location on the same date.
             */
            val maxPartitionSizeBytes = 40 * 1024 * 1024
            val sampleCount = math.min(10, overlappingRasterSources.size)
            val averageItemSizeInBytes = overlappingRasterSources.take(sampleCount).map(item => SizeEstimator.estimate(item)).sum / sampleCount
            val estimatedSizePerKey = averageItemSizeInBytes * dates.length
            val maxSpatialKeysPerPartition = maxPartitionSizeBytes / estimatedSizePerKey
            val indexReduction = math.max(math.ceil(math.log(maxSpatialKeysPerPartition.toDouble) / math.log(2)).toInt - 1, 1)
            SpacePartitioner(finalSpatialBounds)(implicitly,implicitly,new ConfigurableSpatialPartitioner(indexReduction))
          }
        }

        currentClipped.groupByKey(metadataCubePartitioner)
      }

    overlappingRasterSources.map(_._2).foreach(f => {
      val extent = f.geometry.getOrElse(f.bbox.toPolygon()).extent
      if (!checkLatLon(extent)) throw new IllegalArgumentException(s"Geometry or Bounding box provided by the catalog has to be in EPSG:4326, but got ${extent} for catalog entry ${f}")
    })


    //extra check on interior, disabled because it requires an (expensive) lookup of the extent
    /*
    overlappingRasterSources = overlappingRasterSources.filter({ t =>
      t._1.extent.interiorIntersects(cubeExtent)
    })*/

    //avoid computing keys that are anyway out of bounds, with some buffering to avoid throwing away too much

    val geometricFeatures = overlappingRasterSources.map(f => geotrellis.vector.Feature(f._2.geometry.getOrElse(f._2.bbox.toPolygon()), f))


    val keysIfSparse: Option[RDD[(SpatialKey, Iterable[Geometry])]] =
      if (maxSpatialKeyCount > 2) {
        Some(requiredSpatialKeys)
      } else {
        None
      }

    val griddedRasterSources: RDD[(SpatialKey, vector.Feature[Geometry, (RasterSource, Feature)])] =  featuresRDD(geometricFeatures, metadata, targetCRS, keysIfSparse, sc, datacubeParams)


    val filteredSources: RDD[(SpatialKey, vector.Feature[Geometry, (RasterSource, Feature)])] = applySpatialMask(datacubeParams, griddedRasterSources,metadata)


    var requiredSpacetimeKeys: RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])] =
      filteredSources.map { case (spatialKey, geomFeature @ vector.Feature(_, (_, feature))) =>
        (SpaceTimeKey(spatialKey, TemporalKey(feature.nominalDate.toLocalDate.atStartOfDay(ZoneId.of("UTC")))), geomFeature)
      }

    val (maskedSpacetimeKeys, maskedOutKeys) = applySpaceTimeMaskWithMaskedOutKeys(datacubeParams, requiredSpacetimeKeys, metadata)
    requiredSpacetimeKeys = maskedSpacetimeKeys

    if (isUTM && datacubeParams.forall(_.resolveTileOverlap)) {
      //only for utm is just a safeguard to limit to Sentinel-1/2 for now
      //try to resolve overlap before actually reading the data
      val tileWidth = metadata.layout.cellSize.width * metadata.layout.tileCols
      val tileHeight = metadata.layout.cellSize.height * metadata.layout.tileRows
      val bufferDistance = -1.5 * math.max(tileWidth, tileHeight)
      requiredSpacetimeKeys = requiredSpacetimeKeys
        .groupByKey().mapPartitions { partition =>
          // Reprojecting and buffering each feature's footprint is expensive and identical across all keys in the partition.
          val footprintCache = mutable.HashMap.empty[(String, Extent), (Geometry, Geometry, Extent, Point)]
          def cachedFootprint(feature: Feature): (Geometry, Geometry, Extent, Point) =
            footprintCache.getOrElseUpdate((feature.id, feature.bbox), {
              val sourceFootprint = feature.geometry.getOrElse(feature.bbox.toPolygon()).reproject(LatLng, targetCRS)
              /**-
               * Effect of buffer multiplication factor:
               *  - larger buffer -> shrink source footprint more -> tiles close to edge get discarded faster, this matters for scl_dilation
               */
              val shrunkSourceFootprint = sourceFootprint.buffer(bufferDistance)
              (sourceFootprint, shrunkSourceFootprint, sourceFootprint.extent, sourceFootprint.getCentroid)
            })

          partition.flatMap { case (key, sources) =>
            lazy val return_original = sources.map(source => (key, source))

            if (sources.size == 1)
              return_original
            else {
              val keyExtent = metadata.keyToExtent(key.spatialKey)

              val distances = sources.map { case source @ vector.Feature(_, (_, feature)) =>
                //try to detect tiles that are on the edge of the footprint
                val (sourceFootprint, shrunkSourceFootprint, sourceExtent, centroid) = cachedFootprint(feature)
                val fullyContained = sourceFootprint.contains(keyExtent)

                val distanceToFootprint =
                  if (shrunkSourceFootprint.isEmpty)
                    if (fullyContained) keyExtent.distance(centroid)
                    else keyExtent.distance(centroid) + 0.00001 //avoid that distance become zero
                  else
                    keyExtent.distance(shrunkSourceFootprint)

                val distanceBetweenCenters = keyExtent.center.distance(sourceExtent.center)
                ((distanceBetweenCenters, distanceToFootprint, fullyContained), source)
              }

              val smallestDistanceToFootprint = distances
                .map { case ((_, distanceToFootprint, _), _) => distanceToFootprint }.min

              if (smallestDistanceToFootprint > 0) {
                val fullyContained = distances
                  .filter { case ((_, _, contains), _) => contains }
                  .map { case (_, source) => (key, source) }

                if (fullyContained.nonEmpty) fullyContained
                else return_original
              } else {

                /**
                 * In case of overlap, we want to select the extent that is either fully inside the footprint
                 * Or, in case multiple sources satisfy the distance constraint, we prefer the one that has a CRS matching the target CRS
                 *
                 */

                val filteredByDistance = distances.filter { case ((_, distanceToFootprint, _), _) =>
                  distanceToFootprint == 0
                }

                val filteredByCRS = filteredByDistance.filter { case (_, vector.Feature(_, (_, feature))) =>
                  feature.crs contains targetCRS
                }

                if (filteredByCRS.nonEmpty)
                  filteredByCRS.map { case (_, source) => (key, source) }
                else
                  Seq(filteredByDistance.minBy { case ((centerDistance, _, _), _) => centerDistance })
                    .map { case (_, source) => (key, source) }
              }
            }
          }
        }
    }

    (requiredSpacetimeKeys, metadata, maskStrategy, overlappingRasterSources, maskedOutKeys)
  }


  private def clipToGridWithErrorHandling(polygonsRDD: RDD[MultiPolygon], metadata: TileLayerMetadata[SpaceTimeKey]): RDD[(SpatialKey, Geometry)] = {
    // The requested polygons dictate which SpatialKeys will be read from the source files/streams.
    val polygonFeatureRDD: RDD[vector.Feature[MultiPolygon, Unit]] = polygonsRDD.map(vector.Feature(_, ()))
    val clippingFunction: (Extent, vector.Feature[MultiPolygon, Unit], ClipToGrid.Predicates) => Option[vector.Feature[Geometry, Unit]] = (e, f, p) => {
      try {
        clipFeatureToExtent[MultiPolygon, Unit](e, f, p)
      } catch {
        case ex: Exception => throw new IOException(s"load_collection/load_stac: internal error while clipping input geometry ${f.geom} to extent ${e}. Original message: ${ex.getMessage} ", ex)
      }

    }
    val value: RDD[(SpatialKey, vector.Feature[Geometry, Unit])] = ClipToGrid.apply[MultiPolygon, Unit](rdd = polygonFeatureRDD, layout = metadata.layout, clipFeature = clippingFunction)
    val clipped = value.mapValues(_.geom)
    clipped
  }

  def nextPowerOfTwo(n: Int): Int = {
    if (n <= 0) 1
    else 1 << (32 - Integer.numberOfLeadingZeros(n - 1))
  }

  def selectLayoutScheme(extent: ProjectedExtent, multiple_polygons_flag: Boolean, datacubeParams: Option[DataCubeParameters]): LayoutScheme =
    FileLayerProvider.selectLayoutScheme(
      layoutScheme, extent, maxSpatialResolution, multiple_polygons_flag, datacubeParams, experimental
    )

  def readMultibandTileLayer(
    from: ZonedDateTime,
    to: ZonedDateTime,
    boundingBox: ProjectedExtent,
    polygons: Array[MultiPolygon],
    polygons_crs: CRS,
    zoom: Int,
    sc: SparkContext,
    datacubeParams: Option[DataCubeParameters]
  ): MultibandTileLayerRDD[SpaceTimeKey] = {
    val rasterRegionContext = prepareRasterRegions(
      from, to, boundingBox, polygons, polygons_crs, zoom, sc, datacubeParams
    )
    try {
      val loaded = RasterTileLoader.loadRasterRegionsToTiles(
        rasterRegionContext.regions,
        rasterRegionContext.metadata,
        rasterRegionContext.maskStrategy,
        rasterRegionContext.partitioner,
        datacubeParams,
        rasterRegionContext.sources,
        openSearchLinkTitlesWithBandId,
        softErrors,
        openSearchCollectionId
      )
      val cube = rasterRegionContext.maskedOutKeys
        .map(addNoDataTiles(loaded, _, openSearchLinkTitlesWithBandId.size))
        .getOrElse(loaded)
      logger.info(
        s"Created cube for $openSearchCollectionId with metadata ${cube.metadata} " +
          s"and partitioner ${cube.partitioner.get.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index}"
      )
      cube
    } finally {
      rasterRegionContext.unpersist()
    }
  }

  def prepareRasterRegions(
    from: ZonedDateTime,
    to: ZonedDateTime,
    boundingBox: ProjectedExtent,
    polygons: Array[MultiPolygon],
    polygons_crs: CRS,
    zoom: Int,
    sc: SparkContext,
    datacubeParams: Option[DataCubeParameters]
  ): RasterRegionContext = {

    val (keys, metadata, maskStrategy, sources, maskedOutKeysOption) =
      readKeysToRasterSourcesWithMaskedOutKeys(
        from, to, boundingBox, polygons, polygons_crs, zoom, sc, datacubeParams
      )

    val requiredKeys = keys.persist()
    requiredKeys.setName(
      s"FileLayerProvider_keys_${openSearchCollectionId}_${from}_${to}"
    )
    val maskedOutKeys = maskedOutKeysOption.map { k =>
      k.persist().setName(s"FileLayerProvider_masked_out_keys_${openSearchCollectionId}_${from}_${to}")
    }

    try {
      val partitioner =
        createSpaceTimePartitioner(
          metadata.bounds.get.toSpatial,
          datacubeParams,
          maskedOutKeys.map(requiredKeys.keys.union(_)).getOrElse(requiredKeys.keys),
          metadata,
          sources
        )

      val regions =
        convertToRasterRegions(
          requiredKeys,
          metadata.layout,
          datacubeParams
        )

      regions.setName(s"FileCollection-$openSearchCollectionId")

      RasterRegionContext(
        requiredKeys = requiredKeys,
        regions = regions,
        metadata = metadata,
        maskStrategy = maskStrategy,
        partitioner = partitioner,
        sources = sources,
        maskedOutKeys = maskedOutKeys
      )
    } catch {
      case e: Throwable =>
        requiredKeys.unpersist(false)
        maskedOutKeys.foreach(_.unpersist(false))
        throw e
    }
  }

  private[layers] def convertToRasterRegions(
    requiredSpacetimeKeys: RDD[(SpaceTimeKey, vector.Feature[Geometry, (RasterSource, Feature)])],
    layoutDefinition: LayoutDefinition,
    datacubeParams: Option[DataCubeParameters]
  ): RDD[(SpaceTimeKey, (RasterRegion, SourceName))] = {
    val resample = math.abs(layoutDefinition.cellSize.resolution - maxSpatialResolution.resolution) >= 0.0000001 * layoutDefinition.cellSize.resolution
    // Resampling is still needed in case bounding boxes are not aligned with pixels
    // https://github.com/Open-EO/openeo-geotrellis-extensions/issues/69
    val theResampleMethod = datacubeParams.map(_.resampleMethod).getOrElse(NearestNeighbor)

    requiredSpacetimeKeys.sparkContext.setCallSite(s"load_collection: determine raster regions to read resample: ${resample}")

    // Partition on the SpaceTimeKey and group within partitions: a shuffle on the raster source (identity hashCode)
    // routes records differently when map tasks are recomputed (e.g. after executor loss), while a shuffle on the source
    // name sends all keys of a product to a single task. Grouping on the name first keeps hash collisions cheap.
    requiredSpacetimeKeys
      .partitionBy(Partitioner.defaultPartitioner(requiredSpacetimeKeys))
      .mapPartitions(_.toSeq
        .groupBy { case (_, vector.Feature(_, (rasterSource, _))) => rasterSource.name }
        .valuesIterator
        .flatMap(_.groupBy { case (_, vector.Feature(_, (rasterSource, _))) => rasterSource }))
      .flatMap { case (rasterSource, keyedFeatures) =>
        val source = if (resample) {
          //slow path
          rasterSource.tileToLayout(layoutDefinition, theResampleMethod)
        } else {
          //fast path
          new LayoutTileSourceFixed(rasterSource, layoutDefinition, identity)
        }

        keyedFeatures
          .flatMap { case (spaceTimeKey, vector.Feature(_, (rasterSource, _))) =>
            source.rasterRegionForKey(spaceTimeKey.spatialKey) match {
              case Some(rasterRegion) => Some((spaceTimeKey, (rasterRegion, rasterSource.name)))
              case None =>
                logger.warn(s"no RasterRegion for $spaceTimeKey in ${rasterSource.name}")
                None
            }
          }
      }
  }

  private def createSpaceTimePartitioner(
    spatialBounds: KeyBounds[SpatialKey],
    datacubeParams: Option[DataCubeParameters],
    spaceTimeKeys: RDD[SpaceTimeKey],
    metadata: TileLayerMetadata[SpaceTimeKey],
    sources: Seq[(RasterSource, Feature)]
  ): Option[SpacePartitioner[SpaceTimeKey]] = {
    val isSpatialOnly = datacubeParams.exists(p => p.partitionerTemporalResolution != "ByDay" && p.partitionerTemporalResolution != "ByMonth")
    val bandCount = math.max(1, openSearchLinkTitlesWithBandId.size)
    val maxKeys = (spatialBounds.maxKey.col - spatialBounds.minKey.col + 1) * (spatialBounds.maxKey.row - spatialBounds.minKey.row + 1)
    if (maxKeys > 4) {
      if (isSpatialOnly) {
        DatacubeSupport.createPartitioner(datacubeParams, spaceTimeKeys, metadata, bandCount = bandCount)
      } else {
        // Keep the default band count for ByDay/ByMonth so 1-band masks (e.g. SCL) keep enough partitions
        // for Spark's defaultPartitioner to reuse their partitioner when joining with multi-band cubes.
        DatacubeSupport.createPartitioner(datacubeParams, spaceTimeKeys, metadata)
      }
    } else {
      //for low number of spatial keys, we can construct sparse partitioner in a cheaper way
      val keys = metadata.keysForGeometry(toPolygon(metadata.extent))
      val index: PartitionerIndex[SpaceTimeKey] =
        if (isSpatialOnly) {
          val spatialKeys = keys.toArray.distinct
          val byTileTargetMb = datacubeParams.flatMap(_.maxPartitionSize).map(_.toDouble).getOrElse(DatacubeSupport.DEFAULT_BY_TILE_TARGET_PARTITION_SIZE_IN_MB)
          val byTileReduction = datacubeParams
            .flatMap(_.partitionerIndexReduction)
            .getOrElse(DatacubeSupport.computeByTileIndexReduction(metadata, bandCount, byTileTargetMb))
          new ByTileSpacetimePartitioner(if (spatialKeys.nonEmpty) Some(spatialKeys) else None, indexReduction = byTileReduction)
        } else {
          val reduction: Int = datacubeParams.flatMap(_.partitionerIndexReduction).getOrElse(SpaceTimeByMonthPartitioner.DEFAULT_INDEX_REDUCTION)
          val dates = sources.map { case (_, feature) => feature.nominalDate.toLocalDate.atStartOfDay(ZoneId.of("UTC")) }.distinct
          val allKeys: Set[SpaceTimeKey] = for {x <- keys; y <- dates} yield SpaceTimeKey(x, TemporalKey(y))
          val indices = allKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = reduction)).toArray.sorted
          new SparseSpaceTimePartitioner(indices, reduction, theKeys = Some(allKeys.toArray))
        }
      Some(SpacePartitioner(metadata.bounds)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), index))
    }
  }

  override def readMultibandTileLayer(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent, zoom: Int = maxZoom, sc: SparkContext): MultibandTileLayerRDD[SpaceTimeKey] = {
    val targetBBox =
    if(this.layoutScheme.isInstanceOf[FloatingLayoutScheme] && this.maxSpatialResolution.resolution > 2 && this.maxSpatialResolution.resolution < 200) {
      //this check for utm is not good, ideally fileLayerProvider has access to collection metadata that contains information about native projection system
      val center = boundingBox.extent.center.reproject(boundingBox.crs,LatLng)
      val epsg = autoUtmEpsg(center.getX,center.getY)
      val targetCRS = CRS.fromEpsgCode(epsg)
      ProjectedExtent(boundingBox.reproject(targetCRS),targetCRS)
    }else{
      boundingBox
    }
    this.readMultibandTileLayer(from,to,targetBBox,Array(MultiPolygon(targetBBox.extent.toPolygon())),targetBBox.crs,zoom,sc,datacubeParams = Option.empty)
  }

  private def expandToCellSize(extent: Extent, cellSize: CellSize): Extent =
    Extent(
      extent.xmin,
      extent.ymin,
      math.max(extent.xmax, extent.xmin + cellSize.width),
      math.max(extent.ymax, extent.ymin + cellSize.height),
    )


  /**
   *
   * @param feature          The feature
   * @param targetExtent     The target extent to read from 'feature'
   * @param datacubeParams   Data cube parameters
   * @param targetResolution Target resolution to read.
   * @return
   */
  private def deriveRasterSourcesUsingRasterSourceProviders(feature: Feature, targetExtent: ProjectedExtent, datacubeParams: Option[DataCubeParameters] = Option.empty, targetResolution: Option[CellSize] = Option.empty, resolver: BandAssetLinkResolver): Option[(RasterSource, Feature)] = {

    val theResolution = targetResolution.getOrElse(maxSpatialResolution)
    val re = RasterExtent(expandToCellSize(targetExtent.extent,theResolution), theResolution)
    val bandNames = openSearchLinkTitles.toList
    val allBandsMetadata = bandNames.nonEmpty && bandNames.forall(name =>
      SentinelXmlMetadataRasterSourceProvider.metadataBandNames.contains(name))
    val featureExtentInLayout: Option[GridExtent[Long]] =
      computeItemExtentInTargetLayout(feature, re, targetExtent, datacubeParams)
    val byLinkTitle = !fromLoadStac

    val expectedNumberOfBands = openSearchLinkTitlesWithBandId.size

    // Per-band metadata (scale/offset/cell type overrides) plus the RasterSourceDefinition, computed once
    // per requested band, independently of whether the default per-band strategy or a provider's
    // whole-feature `multibandRasterSource` strategy (see below) ends up being used to open the source(s).
    // `readerTargetCellType` converts the asset while it is read; `outputTargetCellType` is the type after
    // applying the pixel value scale/offset.
    case class BandContext(definition: RasterSourceDefinition, pixelValueScale: Double, pixelValueOffset: Double,
                           outputTargetCellType: Option[TargetCellType])

    def buildBandContext(link: Link, bandIndex: Int, bandName: String): BandContext = {
      val pixelValueScale: Double = link.pixelValueScale.getOrElse(1)
      val pixelValueOffset: Double = link.pixelValueOffset.getOrElse(0)

      val dataType = link.datatype
      val nodata =
        if(link.nodata.isEmpty && (link.title.contains("SCENECLASSIFICATION") || link.title.contains("SCL"))) Some(0.0)
        else link.nodata

      val cellTypeSTAC = (dataType, nodata) match {
        case (Some(dt), Some(nd)) =>
          // explicit "nodata": null means no nodata (https://github.com/radiantearth/stac-spec/issues/1401)
          Some(ConvertTargetCellType(dt.withNoData(Option(nd))))
        case (Some(dt), None) =>
          logger.warn(s"STAC item ${feature.id} asset ${link.href} specifies data_type $dt but no nodata value; retaining file data type")
          None
        case _ => None
      }

      //special case handling for data that does not declare nodata properly
      val readerTargetCellType = link.title match {
        // An un-used band called "IMG_DATA_Band_SCL_60m_Tile1_Unit" exists, so not specifying the resulution in the if-check.
        case Some(title) if title.contains("SCENECLASSIFICATION_20M") || title.contains("Band_SCL_") => Some(ConvertTargetCellType(UByteUserDefinedNoDataCellType(0)))
        case Some(title) if title.startsWith("IMG_DATA_") => Some(ConvertTargetCellType(UShortConstantNoDataCellType))
        case Some(title) if fromLoadStac && title.endsWith("0m") && pixelValueOffset < 0 => Some(ConvertTargetCellType(UShortConstantNoDataCellType)) // TODO: get info from Link object
        case Some(title) if fromLoadStac && Seq("SCL_20m", "SCL_60m").contains(title) => Some(ConvertTargetCellType(UByteUserDefinedNoDataCellType(0))) // TODO: get info from Link object
        case _ => cellTypeSTAC
      }

      val outputTargetCellType: Option[TargetCellType] = link.title match {
        // Sentinel 2 bands can have negative values now.
        case Some(title) if title.contains("SCENECLASSIFICATION_20M") || title.contains("Band_SCL_") => None
        case Some(title) if title.startsWith("IMG_DATA_") => Some(ConvertTargetCellType(ShortConstantNoDataCellType))
        case Some(title) if fromLoadStac && title.endsWith("0m") && pixelValueOffset < 0 => Some(ConvertTargetCellType(ShortConstantNoDataCellType)) // TODO: get info from Link object
        case _ => cellTypeSTAC
      }
      val definition = RasterSourceDefinition(link, bandIndex, feature, rootPath, readerTargetCellType, targetExtent, featureExtentInLayout, targetResolution, maxSpatialResolution, datacubeParams, experimental, bandName, softErrors)
      BandContext(definition, pixelValueScale, pixelValueOffset, outputTargetCellType)
    }

    val bandContexts: Seq[Option[BandContext]] = resolver.getBandAssets(feature).map {
      case Some((link, bandIndex, bandName)) => Some(buildBandContext(link, bandIndex, bandName))
      case _ => None
    }

    // Pixel bounds are shared across bands, including after per-product grouping. GeoTIFF providers normally
    // use targetExtent instead of the buffered feature grid used by Sentinel angles and JP2 sources.
    val perPixelAngleGrid = featureExtentInLayout.filter(_ => bandContexts.flatten.exists { context =>
      SentinelXmlMetadataRasterSourceProvider.canProcess(context.definition) &&
        SentinelXmlMetadataRasterSourceProvider.perPixelOutputs.contains(context.definition.bandIndex)
    })

    // Whole-feature strategy: if a single provider in the chain claims *all* present bands, give it a
    // chance to serve them together from one physical source (e.g. all SAR polarisations produced by one
    // terrain-correction pass), instead of opening/processing per band. Falls back to the default
    // per-band strategy below when no provider implements `multibandRasterSource` for this feature.
    val multibandResult: Option[(RasterSourceProvider, RasterSource, Seq[Int])] = {
      val presentDefinitions = bandContexts.flatten.map(_.definition)
      NonEmptyList.fromList(presentDefinitions.toList).flatMap { defs =>
        rasterSourceProviderChain.find(p => defs.toList.forall(p.canProcess)).flatMap { p =>
          p.multibandRasterSource(defs).map { case (source, bandIndicesInSource) => (p, source, bandIndicesInSource) }
        }
      }
    }

    // Each run of consecutive present bands becomes a single selection of the shared source, so that
    // BandCompositeRasterSource reads (and transforms) those bands together; missing bands break a run.
    def bandRuns(bandIndicesInSource: Seq[Int]): Seq[Either[String, Seq[Int]]] = {
      val remainingBands = bandIndicesInSource.iterator
      val runs = mutable.ArrayBuffer[Either[String, mutable.ArrayBuffer[Int]]]()
      bandContexts.zip(bandNames).foreach {
        case (None, bandName) => runs += Left(bandName)
        case (Some(_), _) => runs.lastOption match {
          case Some(Right(run)) => run += remainingBands.next()
          case _ => runs += Right(mutable.ArrayBuffer(remainingBands.next()))
        }
      }
      runs.toSeq.map {
        case Left(bandName) => Left(bandName)
        case Right(indices) => Right(indices.toSeq)
      }
    }

    /**
     * Opens one band through the first provider that claims it, returning the source and whether that provider
     * needs the feature grid as its predefined extent.
     */
    def perBandSource(context: BandContext): (Option[RasterSource], Boolean) = {
      val definition = context.definition
      val provider = rasterSourceProviderChain.find(_.canProcess(definition))
      val usesPredefinedExtent = provider.exists(_.usePredefinedExtent(definition))
      val providedSource = provider.flatMap { p =>
        val source =
          if (p == DefaultRasterSourceProvider)
            DefaultRasterSourceProvider.rasterSource(definition, perPixelAngleGrid)
          else p.rasterSource(definition)
        Option(source)
      }
      // A provider returning an IndexedRasterSource has already selected the band for this definition.
      val bandAlreadySelected = providedSource.exists(_.isInstanceOf[IndexedRasterSource])
      val sourceWithValues = providedSource.map(
        ValueOffsetRasterSource.wrapRasterSource(_, context.pixelValueScale, context.pixelValueOffset, context.outputTargetCellType))
      val source = sourceWithValues.map { s =>
        if (definition.bandIndex > 0 && !bandAlreadySelected) IndexedRasterSource(s, definition.bandIndex) else s
      }
      (source, usesPredefinedExtent)
    }

    case class SourceEntry(source: Option[RasterSource], context: Option[BandContext], bandName: String,
                           usesPredefinedExtent: Boolean)

    val sourceEntries: Seq[SourceEntry] = multibandResult match {
      case Some((provider, source, bandIndicesInSource)) =>
        val usesPredefinedExtent = provider.usePredefinedExtent(bandContexts.flatten.head.definition)
        bandRuns(bandIndicesInSource).map {
          case Right(bands) => SourceEntry(Some(BandSelectionRasterSource(source, bands)), None, "", usesPredefinedExtent)
          case Left(bandName) => SourceEntry(None, None, bandName, usesPredefinedExtent)
        }
      case None => bandContexts.zip(bandNames).map {
        case (Some(context), bandName) =>
          val (source, usesPredefinedExtent) = perBandSource(context)
          SourceEntry(source, Some(context), bandName, usesPredefinedExtent)
        case (None, bandName) => SourceEntry(None, None, bandName, usesPredefinedExtent = false)
      }
    }

    val rasterSources: Seq[Option[RasterSource]] = sourceEntries.map(_.source)
    // Some providers cannot align to the target grid and ask for the feature grid instead (e.g. NetCDF
    // without UCAR or JPEG without a cloud mask).
    val predefinedExtent: Option[GridExtent[Long]] =
      featureExtentInLayout.filter(_ => sourceEntries.exists(_.usesPredefinedExtent))

    if (rasterSources.isEmpty) {
      logger.warn(s"Excluding item ${feature.id} with available assets ${feature.links.map(_.title).mkString("(", ", ", ")")}")
      None
    } else {
      // A metadata-only request without an item grid and without any usable source has no feature grid to fall
      // back to; the target layout is the only grid available for its placeholders.
      val placeholderFeatureGrid =
        if (allBandsMetadata &&
          (feature.rasterExtent.isEmpty || feature.crs.isEmpty) &&
          rasterSources.forall(_.isEmpty))
          None
        else featureExtentInLayout

      def placeholderGridExtent: Option[GridExtent[Long]] = predefinedExtent
        .orElse {
          rasterSources.collectFirst {
            case Some(rasterSource) => rasterSource.gridExtent
          }
        }
        .orElse(if (allBandsMetadata)
          Some(metadataFallbackGrid(placeholderFeatureGrid, re.toGridType[Long]))
        else None)
      // Lazy: a fully available feature needs no placeholder grid and must not open an imagery header for it.
      lazy val gridExtent: GridExtent[Long] = placeholderGridExtent.getOrElse(return None)

      def isMetadataBand(context: Option[BandContext], bandName: String): Boolean =
        context.exists(c => SentinelXmlMetadataRasterSourceProvider.canProcess(c.definition)) ||
          SentinelXmlMetadataRasterSourceProvider.metadataBandNames.contains(bandName)

      // A provider computing a band (e.g. angles from metadata) decides its placeholder cell type, so that a missing
      // asset or soft error does not turn e.g. a float angle band into integer NoData.
      def placeholderCellType(context: Option[BandContext], bandName: String): Option[CellType] =
        rasterSourceProviderChain.view
          .flatMap(_.placeholderCellType(bandName, feature, context.map(_.definition)))
          .headOption

      // Band names come from the request rather than from the resolved asset: a requested metadata band
      // "granule_metadata##N" resolves to an asset whose band name omits the "##N" suffix.
      val sources = NonEmptyList.fromListUnsafe(sourceEntries.toList)
        .map {
          case SourceEntry(Some(rasterSource), _, _, _) => rasterSource
          case SourceEntry(None, context, bandName, _) =>
            val cellType = placeholderCellType(context, bandName).orElse {
              if (isMetadataBand(context, bandName)) Some(FloatConstantNoDataCellType) else None
            }
            cellType match {
              case Some(cellType) => new NoDataRasterSource(cellType, gridExtent, targetExtent.crs)
              case None => NoDataRasterSource.instance(gridExtent, targetExtent.crs)
            }
        }

      val attributes = Predef.Map("date" -> feature.nominalDate.toString)
      val tracker = BatchJobMetadataTracker.tracker("")
      // Sources can be serialized during partitioner construction, before the loader registers its counters.
      if (softErrors) tracker.registerCounter(RasterTileLoader.SOFT_ERROR_MEGAPIXEL_COUNTER)
      val executorTracker = tracker.executorView()

      def composite(sources: NonEmptyList[RasterSource], readFullTile: Boolean): RasterSource =
        new BandCompositeRasterSource(sources, targetExtent.crs, attributes, readFullTile = readFullTile,
          predefinedExtent = predefinedExtent, softErrors = softErrors, metadataTracker = Some(executorTracker))

      if (byLinkTitle && bandIndices.isEmpty) {
        val actualNumberOfBands = bandContexts.size

        if (actualNumberOfBands != expectedNumberOfBands) {
          logger.warn(s"Did not find expected number of bands $expectedNumberOfBands (actual: $actualNumberOfBands) for feature ${feature.id} with links ${feature.links.mkString("Array(", ", ", ")")}")
          return None
        }

        Some((composite(sources, readFullTile = false), feature))
      } else {
        // Non-zero band indices (output bands sourced from a physical multi-band file, e.g. PROBA-V) are already
        // represented via an IndexedRasterSource or BandSelectionRasterSource wrapper (see above).
        // BandCompositeRasterSource.groupedBySource still regroups such wrapped bands by their (delegated)
        // physical source name for the "load per product" read optimization.
        Some((composite(sources, readFullTile = datacubeParams.exists(_.loadPerProduct)), feature))
      }
    }
  }


  /**
   *
   * @param feature
   * @param targetExtent The target extent to read from 'feature'
   * @param datacubeParams Data cube parameters
   * @param targetResolution Target resolution to read.
   * @return
   */
  private def deriveRasterSources(feature: Feature, targetExtent:ProjectedExtent, datacubeParams : Option[DataCubeParameters] = Option.empty, targetResolution: Option[CellSize] = Option.empty): Option[(RasterSource, Feature)] = {
    val resolver = BandAssetLinkResolver(openSearch, openSearchLinkTitles, rootPath, maxSpatialResolution, bandIndices, experimental, maxSoftErrorsRatio)
    deriveRasterSourcesUsingRasterSourceProviders(feature, targetExtent, datacubeParams, targetResolution, resolver)
  }

  private def computeItemExtentInTargetLayout(item: Feature, re: RasterExtent, targetExtent: ProjectedExtent, datacubeParams: Option[DataCubeParameters]) = {
    (item.rasterExtent, item.crs) match {
      case (Some(itemRasterExtent), Some(itemCrs)) =>
        val useNewFeatureExtentIntersectionPossible = isCrsCoveredInHealthCheck(itemCrs) && isCrsCoveredInHealthCheck(targetExtent.crs)
        val alignedToTargetExtent = if (!datacubeParams.exists(_.useNewFeatureExtentIntersection) || !useNewFeatureExtentIntersectionPossible) {
          // logger.info("Using old intersection method between Feature/Item and target extent.")
          // TODO: Remove this after it has been deployed for a while
          /**
           * Several edge cases to cover:
           *  - if feature extent is whole world, it may be invalid in target crs
           *  - if feature is in utm, target extent may be invalid in feature crs
           *    this is why we take intersection
           */
          val targetExtentInLatLon = targetExtent.reproject(itemCrs)
          val featureExtentInLatLon = itemRasterExtent.reproject(itemCrs, LatLng)

          val intersection = featureExtentInLatLon.intersection(targetExtentInLatLon).map(_.buffer(1.0)).getOrElse(featureExtentInLatLon)
          val tmp = expandToCellSize(intersection.reproject(LatLng, targetExtent.crs), re.cellSize)
          re.createAlignedRasterExtent(tmp)
        } else {
          val featureProjectedExtent = ProjectedExtent(itemRasterExtent, itemCrs)
          healthCheckExtentWarn(featureProjectedExtent, s"Feature/Item extent should be valid: ")
          healthCheckExtentWarn(targetExtent, s"Target extent should be valid: ")

          /**
           * Several edge cases to cover:
           *  - if feature extent is whole world, it may be invalid in target crs (tested in readDataCubeWithOpensearchClientUTM)
           *  - if feature is in utm, target extent may be invalid in feature crs
           *    this is why we take intersection.
           *    We convert both extents to a common CRS before taking the intersection.
           *    We give priority to use the target CRS as common CRS, because the intersection will be converted to it anyway
           *    In case the feature extent is invalid in the target CRS, we use the feature CRS as common CRS
           */
          val commonCrs = if (isExtentValidInCrs(featureProjectedExtent, targetExtent.crs)) targetExtent.crs
          else if (isExtentValidInCrs(targetExtent, itemCrs)) itemCrs
          else {
            logger.warn(s"Feature/Item and target extent are not valid within each others range. Using LatLng as fallback.")
            LatLng
          }

          val featureExtentInCommonCRS = safeReproject(featureProjectedExtent, commonCrs)
          val targetExtentInCommonCRS = safeReproject(targetExtent, commonCrs)
          healthCheckExtentWarn(featureExtentInCommonCRS, s"Item extent (${item.id}) should be valid in common CRS: ")

          val intersection = featureExtentInCommonCRS.extent.intersection(targetExtentInCommonCRS.extent)
          val intersectionTargetCrs = intersection match {
            case None =>
              // Item, Asset and Feature mean the same thing in this context.
              logger.warn(s"Item extent $featureExtentInCommonCRS and target extent $targetExtentInCommonCRS do not intersect. (${item.id})")
              // return None // Discard the feature
              // TODO: feature.rasterExtent is not accurate when going over the antimeridian.
              // TODO: Fall back to feature.geometry? Now the fallback is to load the whole tile (Just like old intersection code)
              targetExtent.extent
            case Some(value) => value.reproject(commonCrs, targetExtent.crs)
          }
          var tmp = expandToCellSize(intersectionTargetCrs, re.cellSize)
          val dcp = datacubeParams.getOrElse(new DataCubeParameters())
          val p = math.max(1, dcp.maskingStrategyParameters
            .getOrDefault("erosion_kernel_size", 0.asInstanceOf[Object]).asInstanceOf[Integer]) * 1.0
          val (pixelBufferX, pixelBufferY) = (math.max(p, dcp.pixelBufferX), math.max(p, dcp.pixelBufferY))
          tmp = Extent(
            tmp.xmin - re.cellwidth * pixelBufferX, tmp.ymin - re.cellheight * pixelBufferY,
            tmp.xmax + re.cellwidth * pixelBufferX, tmp.ymax + re.cellheight * pixelBufferY,
          )
          healthCheckExtentWarn(ProjectedExtent(tmp, targetExtent.crs), s"Item extent (${item.id}) should be valid in target CRS: ")
          re.createAlignedRasterExtent(tmp)
        }
        Some(alignedToTargetExtent.toGridType[Long])
      case _ =>
        Some(re.toGridType[Long])
    }
  }

  def loadRasterSourceRDD(boundingBox: ProjectedExtent, from: ZonedDateTime, to: ZonedDateTime, zoom: Int, datacubeParams : Option[DataCubeParameters] = Option.empty, targetResolution: Option[CellSize] = Option.empty): Seq[(RasterSource,Feature)] = {
    require(zoom >= 0) // TODO: remove zoom and sc parameters

    var overlappingFeatures: Seq[Feature] = openSearch.getProducts(
      collectionId = openSearchCollectionId,
      (from.toLocalDate, to.toLocalDate), boundingBox,
      attributeValues, correlationId, ""
    )

    datacubeParams.flatMap(_.timeDimensionFilter).foreach { case condition: OpenEOProcessScriptBuilder =>
      //TODO how do we pass in user context
      overlappingFeatures = overlappingFeatures.filter(f => condition.inputFunction.asInstanceOf[AnyProcess].apply(Map("value" -> f.nominalDate)).apply(f.nominalDate).asInstanceOf[Boolean])
    }

    if (datacubeParams.getOrElse(new DataCubeParameters()).useNewFeatureExtentIntersection2) {
      overlappingFeatures = overlappingFeatures.map(refineFeatureGeometry)
    }

    val reprojectedBoundingBox: ProjectedExtent = targetBoundingBox(boundingBox, layoutScheme)
    val overlappingRasterSources = (for {
      feature <- overlappingFeatures
    } yield  deriveRasterSources(feature,reprojectedBoundingBox, datacubeParams,targetResolution)).flatMap(_.toList)

    val tracker = BatchJobMetadataTracker.tracker("")
    tracker.addInputProducts(
      openSearchCollectionId,
      overlappingRasterSources.map { case (_, feature) => feature.id }.asJava
    )

    // TODO: these geotiffs overlap a bit so for a bbox near the edge, not one but two or even four geotiffs are taken
    //  into account; it's more efficient to filter out the redundant ones

    if (overlappingRasterSources.isEmpty) throw new IllegalArgumentException(s"""Could not find data for your ${if (fromLoadStac) "load_stac" else "load_collection"} request with catalog ID "$openSearchCollectionId". The catalog query had correlation ID "$correlationId" and returned ${overlappingFeatures.size} results.""")

    overlappingRasterSources

  }

  override def loadMetadata(sc: SparkContext): Option[(ProjectedExtent, Array[ZonedDateTime])] =
    metadataCache.get(CacheKey(openSearch, openSearchCollectionId, _rootPath, pathDateExtractor))

  override def readTileLayer(from: ZonedDateTime, to: ZonedDateTime, boundingBox: ProjectedExtent, zoom: Int = maxZoom, sc: SparkContext): TileLayerRDD[SpaceTimeKey] =
    readMultibandTileLayer(from, to, boundingBox, zoom, sc).withContext { singleBandTiles =>
      singleBandTiles.mapValues { multiBandTile => multiBandTile.band(0) }
    }

  override def readMetadata(zoom: Int, sc: SparkContext): TileLayerMetadata[SpaceTimeKey] = {
    val Some((projectedExtent, dates)) = loadMetadata(sc)

    layerMetadata(projectedExtent, dates.head, dates.last, zoom min maxZoom, FloatConstantNoDataCellType, layoutScheme,
      maxSpatialResolution)
  }

  override def collectMetadata(sc: SparkContext): (ProjectedExtent, Array[ZonedDateTime]) = loadMetadata(sc).get

  override def toString: String =
    s"${getClass.getSimpleName}($openSearchCollectionId, ${openSearchLinkTitlesWithBandId.map(_._1).toList.mkString("[", ", ", "]")}, $rootPath)"
}
