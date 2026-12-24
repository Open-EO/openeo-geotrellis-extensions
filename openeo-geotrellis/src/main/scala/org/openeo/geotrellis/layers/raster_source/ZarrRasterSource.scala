package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import dev.zarr.zarrjava.core.{Array => ZArray, Attributes, Group => ZGroup, Node => ZNode}
import dev.zarr.zarrjava.store.{FilesystemStore, S3Store, Store, StoreHandle}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.store.s3.AmazonS3URI
import geotrellis.util.RangeReader
import geotrellis.vector.Extent
import org.openeo.geotrellis.creo.CreoS3Utils
import org.slf4j.LoggerFactory

import java.io.{ByteArrayInputStream, IOException, InputStream}
import java.net.URI
import java.nio.ByteBuffer
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

/**
 * Pure-JVM [[RasterSource]] for Zarr v2 and v3 stores backed by `dev.zarr:zarr-java`.
 *
 * Supports local paths (`FilesystemStore`), S3 (`S3Store` via [[CreoS3Utils]]), and HTTP/HTTPS
 * (read-only [[RangeReader]] store, avoiding OkHttp).
 */
object ZarrRasterSource {
  private val logger = LoggerFactory.getLogger(getClass)

  private val SpatialXNames = Seq("x", "lon", "longitude", "X", "LON")
  private val SpatialYNames = Seq("y", "lat", "latitude", "Y", "LAT")
  private val ReservedCoordNames = (SpatialXNames ++ SpatialYNames ++ Seq("t", "time", "spatial_ref", "crs", "band", "bands")).toSet

  private final case class CachedZarrArray(array: ZArray, metadata: MetadataBundle)

  private val arrayCache: Cache[(String, Option[String]), CachedZarrArray] = Caffeine.newBuilder()
    .maximumSize(64)
    .expireAfterAccess(10, TimeUnit.MINUTES)
    .build()

  private final case class MetadataBundle(
    crs: CRS,
    gridExtent: GridExtent[Long],
    cellType: CellType,
    bandCount: Int,
    noDataValue: Option[Double],
    arrayPath: String,
    rank: Int,
    yAscending: Boolean
  )

  /** Minimal read-only Zarr [[Store]] backed by GeoTrellis [[RangeReader]] for HTTP/HTTPS URLs. */
  private class RangeReaderHttpStore(baseUrl: String) extends Store {
    private val cleanBase = baseUrl.stripSuffix("/")

    private def keyUrl(keys: Array[String]): String = {
      val suffix = keys.filter(k => k != null && k.nonEmpty).mkString("/")
      if (suffix.isEmpty) cleanBase else s"$cleanBase/$suffix"
    }

    override def exists(keys: Array[String]): Boolean = {
      try {
        CachingRangeReader.forRemote(keyUrl(keys)).totalLength >= 0L
      } catch {
        case _: Exception => false
      }
    }

    override def get(keys: Array[String]): ByteBuffer = {
      try {
        val rr = CachingRangeReader.forRemote(keyUrl(keys))
        val len = rr.totalLength.toInt
        ByteBuffer.wrap(rr.readRange(0L, len))
      } catch {
        case _: Exception => null
      }
    }

    override def get(keys: Array[String], start: Long): ByteBuffer = {
      try {
        val rr = CachingRangeReader.forRemote(keyUrl(keys))
        val len = (rr.totalLength - start).toInt
        if (len <= 0) ByteBuffer.allocate(0)
        else ByteBuffer.wrap(rr.readRange(start, len))
      } catch {
        case _: Exception => null
      }
    }

    override def get(keys: Array[String], start: Long, end: Long): ByteBuffer = {
      try {
        val rr = CachingRangeReader.forRemote(keyUrl(keys))
        val len = math.max(0L, end - start).toInt
        if (len <= 0) ByteBuffer.allocate(0)
        else ByteBuffer.wrap(rr.readRange(start, len))
      } catch {
        case _: Exception => null
      }
    }

    override def set(keys: Array[String], bytes: ByteBuffer): Unit =
      throw new UnsupportedOperationException("RangeReaderHttpStore is read-only")

    override def delete(keys: Array[String]): Unit =
      throw new UnsupportedOperationException("RangeReaderHttpStore is read-only")

    override def resolve(keys: String*): StoreHandle = new StoreHandle(this, keys: _*)

    override def getInputStream(keys: Array[String], start: Long, end: Long): InputStream = {
      val buf = get(keys, start, end)
      if (buf == null) null
      else {
        val arr = new Array[Byte](buf.remaining())
        buf.get(arr)
        new ByteArrayInputStream(arr)
      }
    }

    override def getSize(keys: Array[String]): Long = {
      try {
        CachingRangeReader.forRemote(keyUrl(keys)).totalLength
      } catch {
        case _: Exception => -1L
      }
    }
  }

  /**
   * Parses GDAL-style `ZARR:"/path/to/store.zarr":/array` or plain `/path/to/store.zarr` paths.
   */
  def parseSource(source: String, bandName: Option[String] = None): (String, Option[String]) = {
    if (source.startsWith("ZARR:")) {
      val rest = source.substring("ZARR:".length)
      if (rest.startsWith("\"")) {
        val close = rest.indexOf('"', 1)
        if (close > 1) {
          val storePath = rest.substring(1, close)
          val arrayOpt =
            if (close + 1 < rest.length && rest.charAt(close + 1) == ':') {
              Some(rest.substring(close + 2).stripPrefix("/")).filter(_.nonEmpty)
            } else bandName
          return (storePath, arrayOpt)
        }
      }
      val colon = rest.lastIndexOf(':')
      if (colon > 0 && !rest.substring(colon).startsWith("://")) {
        return (rest.substring(0, colon), Some(rest.substring(colon + 1).stripPrefix("/")).filter(_.nonEmpty))
      }
      (rest, bandName)
    } else {
      (source, bandName)
    }
  }

  private def openStore(path: String): Store = {
    val normalized = RangeReaderUtils.normalizePath(path)
    if (RangeReaderUtils.isS3(normalized)) {
      val s3Uri = new AmazonS3URI(normalized)
      val bucket = s3Uri.getBucket
      val prefix = Option(s3Uri.getKey).map(_.stripPrefix("/").stripSuffix("/")).filter(_.nonEmpty).orNull
      new S3Store(CreoS3Utils.getS3Client(s3Uri), bucket, prefix)
    } else if (RangeReaderUtils.isHttp(normalized)) {
      new RangeReaderHttpStore(normalized)
    } else {
      new FilesystemStore(RangeReaderUtils.toLocalPath(normalized))
    }
  }

  private def inferCellType(ma2Type: ucar.ma2.DataType, noData: Option[Double]): CellType = {
    ma2Type match {
      case ucar.ma2.DataType.UBYTE =>
        noData.map(nd => UByteUserDefinedNoDataCellType(nd.toInt.toByte)).getOrElse(UByteCellType)
      case ucar.ma2.DataType.USHORT =>
        noData.map(nd => UShortUserDefinedNoDataCellType(nd.toInt.toShort)).getOrElse(UShortCellType)
      case ucar.ma2.DataType.BYTE =>
        noData.map(nd => ByteUserDefinedNoDataCellType(nd.toByte)).getOrElse(ByteCellType)
      case ucar.ma2.DataType.SHORT =>
        noData.map(nd => ShortUserDefinedNoDataCellType(nd.toShort)).getOrElse(ShortCellType)
      case ucar.ma2.DataType.UINT =>
        IntCellType
      case ucar.ma2.DataType.INT =>
        noData.map(nd => IntUserDefinedNoDataCellType(nd.toInt)).getOrElse(IntCellType)
      case ucar.ma2.DataType.FLOAT =>
        noData.filterNot(_.isNaN).map(nd => FloatUserDefinedNoDataCellType(nd.toFloat)).getOrElse(FloatConstantNoDataCellType)
      case ucar.ma2.DataType.DOUBLE =>
        noData.filterNot(_.isNaN).map(nd => DoubleUserDefinedNoDataCellType(nd)).getOrElse(DoubleConstantNoDataCellType)
      case _ =>
        DoubleConstantNoDataCellType
    }
  }

  private def parseNumericFillValue(fillValue: Any): Option[Double] = fillValue match {
    case null => None
    case n: Number =>
      val d = n.doubleValue()
      if (d.isNaN) None else Some(d)
    case s: String =>
      scala.util.Try(s.toDouble).toOption.filterNot(_.isNaN)
    case _ => None
  }
}

case class ZarrRasterSource(
  path: String,
  arrayName: Option[String] = None,
  override val targetCellType: Option[TargetCellType] = None
) extends RasterSource {
  import ZarrRasterSource._

  @transient private lazy val logger = LoggerFactory.getLogger(getClass)

  private lazy val sourcePath: String = arrayName.map(a => s"""ZARR:"$path":/$a""").getOrElse(path)

  @transient private lazy val cachedEntry: CachedZarrArray = {
    val key = (RangeReaderUtils.normalizePath(path), arrayName)
    val existing = arrayCache.getIfPresent(key)
    if (existing != null) existing
    else {
      val loaded = loadArrayAndMetadata()
      arrayCache.put(key, loaded)
      loaded
    }
  }

  private def baseMetadata: MetadataBundle = cachedEntry.metadata

  override def metadata: RasterMetadata = this

  override def name: SourceName = OpenEoSourcePath(sourcePath)

  override def crs: CRS = baseMetadata.crs

  override def bandCount: Int = baseMetadata.bandCount

  override def cellType: CellType = dstCellType.getOrElse(baseMetadata.cellType)

  override def gridExtent: GridExtent[Long] = baseMetadata.gridExtent

  override def resolutions: List[CellSize] = List(gridExtent.cellSize)

  override def attributes: Map[String, String] =
    Map("path" -> path) ++ arrayName.map("array" -> _)

  override def attributesForBand(band: Int): Map[String, String] = attributes + ("band_index" -> band.toString)

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val bounds = gridExtent.gridBoundsFor(extent, clamp = false)
    read(bounds, bands)
  }

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    bounds.intersection(gridExtent.dimensions).map { intersection =>
      val requestedBands = if (bands.isEmpty) 0 until bandCount else bands
      requestedBands.foreach { band =>
        require(band >= 0 && band < bandCount, s"Invalid band index $band for $sourcePath with $bandCount band(s)")
      }
      val tiles = readBands(intersection, requestedBands)
      convertRaster(Raster(MultibandTile(tiles), gridExtent.extentFor(intersection)))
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
    ResamplingRasterSource(this, resampleTarget, method, strategy, targetCellType)

  private def readBands(bounds: GridBounds[Long], bands: Seq[Int]): Seq[Tile] = {
    val zArray = cachedEntry.array

    val totalRows = baseMetadata.gridExtent.rows
    val width = bounds.width.toInt
    val height = bounds.height.toInt
    val flipY = baseMetadata.yAscending
    val rowStart = if (flipY) totalRows - 1L - bounds.rowMax else bounds.rowMin
    val colStart = bounds.colMin
    val noDataValue = baseMetadata.noDataValue

    bands.map { bandIndex =>
      val (offset, shape) =
        if (baseMetadata.rank == 3) (Array(bandIndex.toLong, rowStart, colStart), Array(1L, height.toLong, width.toLong))
        else (Array(rowStart, colStart), Array(height.toLong, width.toLong))

      val raw = zArray.read(offset, shape)
      val reduced = if (baseMetadata.rank == 3) raw.reduce(0) else raw
      NetCDFRasterSource.ma2ArrayToTile(
        values = reduced,
        width = width,
        height = height,
        cellType = baseMetadata.cellType,
        noDataValue = noDataValue,
        flipY = flipY
      )
    }
  }

  private def loadArrayAndMetadata(): CachedZarrArray = {
    val store = openStore(path)
    val rootNode = ZNode.open(store.resolve())

    rootNode match {
      case zArray: ZArray =>
        CachedZarrArray(zArray, buildMetadataFromArray(store, None, zArray, arrayPath = ""))
      case zGroup: ZGroup =>
        val (selectedName, zArray) = selectDataArray(zGroup)
        CachedZarrArray(zArray, buildMetadataFromArray(store, Some(zGroup), zArray, arrayPath = selectedName))
      case other =>
        throw new IOException(s"Unsupported Zarr node type ${other.getClass.getName} at $path")
    }
  }

  private def selectDataArray(group: ZGroup): (String, ZArray) = {
    arrayName match {
      case Some(name) =>
        val clean = name.stripPrefix("/")
        val node = scala.util.Try(group.get(clean.split("/").filter(_.nonEmpty))).toOption.orNull
        node match {
          case arr: ZArray => (clean, arr)
          case _ =>
            // Fallback for single-array Zarr stores whose array name differs from the catalog band name
            val candidates = group.list().iterator().asScala.collect { case arr: ZArray => arr }.filter { arr =>
              val leaf = arr.storeHandle.keys.lastOption.getOrElse("")
              !ReservedCoordNames.contains(leaf) && arr.metadata().ndim() >= 2
            }.toSeq
            if (candidates.size == 1) {
              val only = candidates.head
              (only.storeHandle.keys.mkString("/"), only)
            } else {
              throw new IllegalArgumentException(s"Zarr path '$clean' in $path is not an array")
            }
        }
      case None =>
        val children = group.list().iterator().asScala.toSeq
        val candidate = children.collect { case arr: ZArray => arr }.find { arr =>
          val leaf = arr.storeHandle.keys.lastOption.getOrElse("")
          !ReservedCoordNames.contains(leaf) && arr.metadata().ndim() >= 2
        }.getOrElse {
          throw new IOException(s"No 2D/3D data array found in Zarr group $path")
        }
        val relPath = candidate.storeHandle.keys.mkString("/")
        (relPath, candidate)
    }
  }

  private def buildMetadataFromArray(store: Store, groupOpt: Option[ZGroup], zArray: ZArray, arrayPath: String): MetadataBundle = {
    val md = zArray.metadata()
    val rank = md.ndim()
    require(rank == 2 || rank == 3, s"Only 2D or 3D Zarr arrays are supported, got rank $rank for $sourcePath")

    val shape = md.shape
    val bandCount = if (rank == 3) shape(0).toInt else 1
    val rows = shape(rank - 2)
    val cols = shape(rank - 1)

    val arrayAttrs = Option(md.attributes()).getOrElse(new Attributes())
    val groupAttrs = groupOpt.flatMap(g => Option(g.metadata().attributes())).getOrElse(new Attributes())

    val (xCoordsOpt, yCoordsOpt) = groupOpt match {
      case Some(group) =>
        val dimNames = extractDimensionNames(arrayAttrs)
        val xName = dimNames.flatMap(_.lastOption).orElse(findCoordName(group, SpatialXNames))
        val yName = dimNames.flatMap(d => if (d.length >= 2) Some(d(d.length - 2)) else None)
          .orElse(findCoordName(group, SpatialYNames))
        (xName.flatMap(read1DCoords(group, _)), yName.flatMap(read1DCoords(group, _)))
      case None =>
        (None, None)
    }

    val (gridExtent, yAscending) = (xCoordsOpt, yCoordsOpt) match {
      case (Some(xs), Some(ys)) if xs.nonEmpty && ys.nonEmpty =>
        val xRes = if (xs.length > 1) math.abs(xs(1) - xs(0)) else 1.0
        val yRes = if (ys.length > 1) math.abs(ys(1) - ys(0)) else 1.0
        val ascending = ys.length > 1 && ys.head < ys.last
        val extent = Extent(xs.min - xRes / 2.0, ys.min - yRes / 2.0, xs.max + xRes / 2.0, ys.max + yRes / 2.0)
        (GridExtent[Long](extent, CellSize(xRes, yRes)), ascending)
      case _ =>
        (GridExtent[Long](Extent(0.0, 0.0, cols.toDouble, rows.toDouble), CellSize(1.0, 1.0)), false)
    }

    val crs = resolveCrs(groupOpt, arrayAttrs, groupAttrs)
    val noData = parseNumericFillValue(md.parsedFillValue()).orElse(parseNumericFillValue(arrayAttrs.get("_FillValue")))
    val cellType = inferCellType(md.dataType().getMA2DataType, noData)

    MetadataBundle(crs, gridExtent, cellType, bandCount, noData, arrayPath, rank, yAscending)
  }

  private def extractDimensionNames(attrs: Attributes): Option[Seq[String]] = {
    Option(attrs.get("_ARRAY_DIMENSIONS")).collect {
      case list: java.util.List[_] => list.asScala.map(_.toString).toSeq
    }
  }

  private def findCoordName(group: ZGroup, candidates: Seq[String]): Option[String] =
    candidates.find { name =>
      try {
        group.get(name) != null
      } catch {
        case _: Exception => false
      }
    }

  private def read1DCoords(group: ZGroup, name: String): Option[Array[Double]] = {
    try {
      group.get(name) match {
        case arr: ZArray if arr.metadata().ndim() == 1 =>
          val data = arr.read()
          val n = data.getSize.toInt
          val out = Array.ofDim[Double](n)
          val idx = data.getIndex
          var i = 0
          while (i < n) {
            out(i) = data.getDouble(idx.set(i))
            i += 1
          }
          Some(out)
        case _ => None
      }
    } catch {
      case _: Exception => None
    }
  }

  private def resolveCrs(groupOpt: Option[ZGroup], arrayAttrs: Attributes, groupAttrs: Attributes): CRS = {
    def crsFromMap(map: java.util.Map[_, _]): Option[CRS] = {
      Option(map.get("wkt")).orElse(Option(map.get("crs_wkt"))).orElse(Option(map.get("spatial_ref")))
        .map(_.toString).flatMap(CRS.fromWKT)
        .orElse(Option(map.get("code")).orElse(Option(map.get("proj:code"))).map(_.toString).flatMap(s => scala.util.Try(CRS.fromName(s)).toOption))
        .orElse(Option(map.get("proj:epsg")).collect { case n: Number => CRS.fromEpsgCode(n.intValue()) })
        .orElse {
          if (Option(map.get("grid_mapping_name")).map(_.toString).contains("latitude_longitude")) Some(LatLng)
          else None
        }
    }

    def crsFromAttrs(attrs: Attributes): Option[CRS] = {
      Option(attrs.get("_CRS")).collect { case m: java.util.Map[_, _] => m }.flatMap(crsFromMap)
        .orElse(crsFromMap(attrs))
    }

    val gridMappingName = Option(arrayAttrs.get("grid_mapping")).map(_.toString)
    val gridMappingCrs = for {
      group <- groupOpt
      gmName <- gridMappingName.orElse(Some("spatial_ref")).orElse(Some("crs"))
      gmAttrs <- scala.util.Try {
        group.get(gmName) match {
          case arr: ZArray => Option(arr.metadata().attributes())
          case _ => None
        }
      }.toOption.flatten
      crs <- crsFromAttrs(gmAttrs)
    } yield crs

    gridMappingCrs
      .orElse(crsFromAttrs(arrayAttrs))
      .orElse(crsFromAttrs(groupAttrs))
      .getOrElse {
        logger.warn(s"No CRS metadata found in Zarr store $sourcePath, defaulting to EPSG:4326.")
        LatLng
      }
  }
}
