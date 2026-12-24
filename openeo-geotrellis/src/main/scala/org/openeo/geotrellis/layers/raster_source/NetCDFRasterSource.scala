package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine, RemovalCause}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.vector.Extent
import org.slf4j.LoggerFactory
import ucar.ma2.{InvalidRangeException, Range, Section}
import ucar.nc2.{NetcdfFile, NetcdfFiles, Variable}

import java.io.IOException
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

object NetCDFRasterSource {
  private val logger = LoggerFactory.getLogger(getClass)

  private val NetcdfHandleCacheSize: Long =
    sys.env.get("NETCDF_HANDLE_CACHE_SIZE")
      .orElse(sys.env.get("GDAL_DATASET_CACHE_SIZE"))
      .flatMap(_.trim.toLongOption)
      .filter(_ > 0L)
      .getOrElse(32L)

  private final class CachedNetcdfHandle(val ncFile: NetcdfFile) {
    @volatile private var closed: Boolean = false

    def isClosed: Boolean = closed

    def use[T](f: NetcdfFile => T): Option[T] = synchronized {
      if (closed) None
      else Some(f(ncFile))
    }

    def close(): Unit = synchronized {
      if (!closed) {
        closed = true
        try ncFile.close() catch { case _: Exception => () }
      }
    }
  }

  private val netcdfHandleCache: Cache[String, CachedNetcdfHandle] = Caffeine.newBuilder()
    .maximumSize(NetcdfHandleCacheSize)
    .expireAfterAccess(5, TimeUnit.MINUTES)
    .removalListener((_: String, handle: CachedNetcdfHandle, _: RemovalCause) => {
      if (handle != null) handle.close()
    })
    .build()

  private val metadataCache: Cache[(String, String), MetadataBundle] = Caffeine.newBuilder()
    .maximumSize(4096)
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  case class ParsedSource(path: String, variableName: String)

  def fromSource(source: String, targetCellType: Option[TargetCellType] = None): NetCDFRasterSource = {
    val parsed = parseSource(source)
    NetCDFRasterSource(parsed.path, parsed.variableName, targetCellType)
  }

  def parseSource(source: String): ParsedSource = {
    val prefix = "NETCDF:"
    require(source.startsWith(prefix), s"Unsupported NetCDF source syntax: $source")

    val withoutPrefix = source.substring(prefix.length)
    if (withoutPrefix.startsWith("\"")) {
      val closingQuote = withoutPrefix.indexOf('"', 1)
      require(closingQuote > 1 && closingQuote + 1 < withoutPrefix.length && withoutPrefix.charAt(closingQuote + 1) == ':',
        s"Unsupported quoted NetCDF source syntax: $source")
      val path = withoutPrefix.substring(1, closingQuote)
      val variableName = withoutPrefix.substring(closingQuote + 2)
      ParsedSource(path, variableName)
    } else {
      val separator = withoutPrefix.lastIndexOf(':')
      require(separator > 0 && separator < withoutPrefix.length - 1, s"Unsupported NetCDF source syntax: $source")
      val path = withoutPrefix.substring(0, separator)
      val variableName = withoutPrefix.substring(separator + 1)
      ParsedSource(path, variableName)
    }
  }

  private case class MetadataBundle(
    crs: CRS,
    gridExtent: GridExtent[Long],
    cellType: CellType,
    bandCount: Int,
    noDataValue: Option[Double],
    rank: Int,
    yAscending: Boolean
  )

  private def openFreshNetcdfFile(normalized: String): NetcdfFile = {
    if (RangeReaderUtils.isRemote(normalized)) {
      val raf = RangeReaderRandomAccessFile.open(normalized)
      try {
        NetcdfFiles.open(raf, normalized, null, null)
      } catch {
        case t: Throwable =>
          raf.close()
          throw t
      }
    } else {
      val localPath = RangeReaderUtils.toLocalPath(normalized).toString
      NetcdfFiles.open(localPath)
    }
  }

  private[raster_source] def openNetcdfFile[T](path: String)(f: NetcdfFile => T): T = {
    val normalized = RangeReaderUtils.normalizePath(path)
    var attempt = 0
    while (attempt < 2) {
      val existing = netcdfHandleCache.getIfPresent(normalized)
      val handle =
        if (existing != null && !existing.isClosed) existing
        else {
          val opened = new CachedNetcdfHandle(openFreshNetcdfFile(normalized))
          val prev = netcdfHandleCache.asMap().putIfAbsent(normalized, opened)
          if (prev != null && !prev.isClosed) {
            opened.close()
            prev
          } else {
            if (prev != null) netcdfHandleCache.put(normalized, opened)
            opened
          }
        }

      try {
        handle.use(f) match {
          case Some(result) => return result
          case None =>
            netcdfHandleCache.invalidate(normalized)
            attempt += 1
        }
      } catch {
        case e: IOException =>
          netcdfHandleCache.invalidate(normalized)
          throw e
      }
    }
    throw new IOException(s"Failed to access NetCDF/HDF file $normalized after cache retry")
  }

  private[raster_source] def invalidateCaches(): Unit = {
    netcdfHandleCache.invalidateAll()
    metadataCache.invalidateAll()
  }

  /**
   * Converts a 2D `ucar.ma2.Array` directly into a GeoTrellis [[Tile]] matching `cellType`,
   * avoiding intermediate `Array[Double]` allocations on native integral/float types.
   */
  private[raster_source] def ma2ArrayToTile(
    values: ucar.ma2.Array,
    width: Int,
    height: Int,
    cellType: CellType,
    noDataValue: Option[Double],
    flipY: Boolean
  ): Tile = {
    val raw1D = values.copyTo1DJavaArray()

    def flipRows[A](arr: Array[A]): Array[A] = {
      if (!flipY || height <= 1) return arr
      val out = arr.clone()
      var r = 0
      while (r < height) {
        System.arraycopy(arr, (height - 1 - r) * width, out, r * width, width)
        r += 1
      }
      out
    }

    (raw1D, cellType) match {
      case (bytes: Array[Byte], ct: UByteCells) =>
        UByteArrayTile(flipRows(bytes), width, height, ct)
      case (bytes: Array[Byte], ct: ByteCells) =>
        ByteArrayTile(flipRows(bytes), width, height, ct)
      case (shorts: Array[Short], ct: UShortCells) =>
        UShortArrayTile(flipRows(shorts), width, height, ct)
      case (shorts: Array[Short], ct: ShortCells) =>
        ShortArrayTile(flipRows(shorts), width, height, ct)
      case (ints: Array[Int], ct: IntCells) =>
        IntArrayTile(flipRows(ints), width, height, ct)
      case (floats: Array[Float], ct: FloatCells) =>
        FloatArrayTile(flipRows(floats), width, height, ct)
      case (doubles: Array[Double], ct: DoubleCells) =>
        DoubleArrayTile(flipRows(doubles), width, height, ct)
      case _ =>
        val data = Array.ofDim[Double](width * height)
        val index = values.getIndex
        var row = 0
        while (row < height) {
          val srcRow = if (flipY) (height - 1 - row) else row
          var col = 0
          while (col < width) {
            val value = values.getDouble(index.set(srcRow, col))
            data(row * width + col) =
              if (noDataValue.exists(nd => java.lang.Double.compare(nd, value) == 0)) Double.NaN else value
            col += 1
          }
          row += 1
        }
        DoubleArrayTile(data, width, height).convert(cellType)
    }
  }

  private[raster_source] def inferCellType(variable: Variable, noData: Option[Double], sourceDesc: String): CellType = {
    val unsigned = Option(variable.attributes().findAttributeIgnoreCase("_Unsigned"))
      .exists(_.getStringValue.equalsIgnoreCase("true"))

    variable.getDataType match {
      case ucar.ma2.DataType.UBYTE =>
        noData.map(nd => UByteUserDefinedNoDataCellType(nd.toInt.toByte)).getOrElse(UByteCellType)
      case ucar.ma2.DataType.USHORT =>
        noData.map(nd => UShortUserDefinedNoDataCellType(nd.toInt.toShort)).getOrElse(UShortCellType)
      case ucar.ma2.DataType.BYTE =>
        if (unsigned) noData.map(nd => UByteUserDefinedNoDataCellType(nd.toInt.toByte)).getOrElse(UByteCellType)
        else noData.map(nd => ByteUserDefinedNoDataCellType(nd.toByte)).getOrElse(ByteCellType)
      case ucar.ma2.DataType.SHORT =>
        if (unsigned) noData.map(nd => UShortUserDefinedNoDataCellType(nd.toInt.toShort)).getOrElse(UShortCellType)
        else noData.map(nd => ShortUserDefinedNoDataCellType(nd.toShort)).getOrElse(ShortCellType)
      case ucar.ma2.DataType.UINT =>
        IntCellType
      case ucar.ma2.DataType.INT =>
        noData.map(nd => IntUserDefinedNoDataCellType(nd.toInt)).getOrElse(IntCellType)
      case ucar.ma2.DataType.FLOAT =>
        noData.map(nd => FloatUserDefinedNoDataCellType(nd.toFloat)).getOrElse(FloatCellType)
      case ucar.ma2.DataType.DOUBLE =>
        noData.map(nd => DoubleUserDefinedNoDataCellType(nd)).getOrElse(DoubleCellType)
      case _ =>
        logger.warn(s"Unsupported datatype ${variable.getDataType} for $sourceDesc. Falling back to DoubleConstantNoDataCellType.")
        DoubleConstantNoDataCellType
    }
  }

  private[raster_source] def readNumericAttribute(variable: Variable, names: Seq[String]): Option[Double] = {
    names.view.flatMap { name =>
      Option(variable.attributes().findAttributeIgnoreCase(name))
        .flatMap(attr => Option(attr.getNumericValue))
        .map(_.doubleValue())
    }.headOption
  }
}

case class NetCDFRasterSource(path: String, variableName: String, override val targetCellType: Option[TargetCellType] = None) extends RasterSource {
  import NetCDFRasterSource._

  @transient private lazy val logger = LoggerFactory.getLogger(getClass)

  @transient private lazy val baseMetadata: MetadataBundle = {
    val key = (RangeReaderUtils.normalizePath(path), variableName)
    val cached = metadataCache.getIfPresent(key)
    if (cached != null) cached
    else {
      val loaded = loadMetadata()
      metadataCache.put(key, loaded)
      loaded
    }
  }
  private lazy val sourcePath: String = s"""NETCDF:"$path":$variableName"""

  override def metadata: RasterMetadata = this

  override protected def reprojection(targetCRS: CRS, resampleTarget: ResampleTarget, method: ResampleMethod, strategy: OverviewStrategy): RasterSource = {
    ReprojectingRasterSource(this, targetCRS, resampleTarget, method, strategy, targetCellType = targetCellType)
  }

  override def resample(resampleTarget: ResampleTarget, method: ResampleMethod, strategy: OverviewStrategy): RasterSource = {
    ResamplingRasterSource(this, resampleTarget, method, strategy, targetCellType)
  }

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val bounds = gridExtent.gridBoundsFor(extent, clamp = false)
    read(bounds, bands)
  }

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    bounds.intersection(gridExtent.dimensions).map { intersection =>
      val requestedBands = if (bands.isEmpty) 0 until bandCount else bands
      validateBandIndices(requestedBands)

      val tiles = requestedBands.map(band => readBand(intersection, band))
      convertRaster(Raster(MultibandTile(tiles), gridExtent.extentFor(intersection)))
    }
  }

  override def convert(targetCellType: TargetCellType): RasterSource = copy(targetCellType = Some(targetCellType))

  override def name: SourceName = OpenEoSourcePath(sourcePath)

  override def crs: CRS = baseMetadata.crs

  override def bandCount: Int = baseMetadata.bandCount

  override def cellType: CellType = dstCellType.getOrElse(baseMetadata.cellType)

  override def gridExtent: GridExtent[Long] = baseMetadata.gridExtent

  override def resolutions: List[CellSize] = List(gridExtent.cellSize)

  override def attributes: Map[String, String] = Map("path" -> path, "variable" -> variableName)

  override def attributesForBand(band: Int): Map[String, String] = attributes + ("band_index" -> band.toString)

  private def validateBandIndices(bands: Seq[Int]): Unit = {
    bands.foreach { band =>
      require(band >= 0 && band < bandCount, s"Invalid band index $band for $sourcePath with $bandCount band(s)")
    }
  }

  private def readBand(bounds: GridBounds[Long], bandIndex: Int): Tile = {
    withDataset { dataset =>
      val variable = requiredVariable(dataset, variableName)
      val totalRows = baseMetadata.gridExtent.rows.toInt
      val section = buildSection(bounds, bandIndex, totalRows)
      val values = try {
        val raw = variable.read(section)
        if (baseMetadata.rank == 3) raw.reduce(0) else raw
      } catch {
        case e: InvalidRangeException =>
          throw new IOException(s"Invalid read bounds $bounds for $sourcePath", e)
      }

      ma2ArrayToTile(
        values = values,
        width = bounds.width.toInt,
        height = bounds.height.toInt,
        cellType = baseMetadata.cellType,
        noDataValue = baseMetadata.noDataValue,
        flipY = baseMetadata.yAscending
      )
    }
  }

  private def buildSection(bounds: GridBounds[Long], bandIndex: Int, totalRows: Int): Section = {
    val rowRange =
      if (baseMetadata.yAscending) {
        val fileRowMin = totalRows - 1 - bounds.rowMax.toInt
        val fileRowMax = totalRows - 1 - bounds.rowMin.toInt
        new Range(fileRowMin, fileRowMax)
      } else {
        new Range(bounds.rowMin.toInt, bounds.rowMax.toInt)
      }
    val colRange = new Range(bounds.colMin.toInt, bounds.colMax.toInt)
    val ranges =
      if (baseMetadata.rank == 3) Seq(new Range(bandIndex, bandIndex), rowRange, colRange)
      else Seq(rowRange, colRange)
    new Section(ranges.asJava)
  }

  private def loadMetadata(): MetadataBundle = {
    withDataset { dataset =>
      val variable = requiredVariable(dataset, variableName)
      val rank = variable.getRank
      require(rank == 2 || rank == 3, s"Only rank-2 or rank-3 NetCDF variables are supported, got rank $rank for $sourcePath")

      val dimensions = variable.getDimensions.asScala
      val yDimension = dimensions(rank - 2).getShortName
      val xDimension = dimensions(rank - 1).getShortName

      val xValues = readCoordinateVariable(dataset, xDimension)
      val yValues = readCoordinateVariable(dataset, yDimension)

      val xResolution = if (xValues.length > 1) math.abs(xValues(1) - xValues(0)) else 1.0
      val yResolution = if (yValues.length > 1) math.abs(yValues(1) - yValues(0)) else 1.0
      val yAscending = yValues.length > 1 && yValues.head < yValues.last

      val xmin = xValues.min - xResolution / 2.0
      val xmax = xValues.max + xResolution / 2.0
      val ymin = yValues.min - yResolution / 2.0
      val ymax = yValues.max + yResolution / 2.0
      val gridExtent = GridExtent[Long](Extent(xmin, ymin, xmax, ymax), CellSize(xResolution, yResolution))

      val bandCount = if (rank == 3) dimensions.head.getLength else 1
      val noData = readNumericAttribute(variable, Seq("_FillValue", "missing_value"))
      val cellType = inferCellType(variable, noData, sourcePath)
      val crs = resolveCrs(dataset, variable)

      MetadataBundle(crs, gridExtent, cellType, bandCount, noData, rank, yAscending)
    }
  }

  private def resolveCrs(dataset: NetcdfFile, variable: Variable): CRS = {
    val mappedVariableName = Option(variable.findAttributeString("grid_mapping", null))
    val mappedVariable = mappedVariableName.flatMap(name => Option(dataset.findVariable(name)))
    val wkt = mappedVariable.flatMap(v =>
      Option(v.findAttributeString("spatial_ref", null))
        .orElse(Option(v.findAttributeString("crs_wkt", null)))
    )

    wkt.flatMap(CRS.fromWKT).orElse {
      val isGeographic = mappedVariable.exists(v => Option(v.findAttributeString("grid_mapping_name", null)).contains("latitude_longitude"))
      if (isGeographic) Some(LatLng) else None
    }.getOrElse {
      logger.warn(s"No CRS metadata found for $sourcePath, defaulting to EPSG:4326.")
      LatLng
    }
  }

  private def readCoordinateVariable(dataset: NetcdfFile, name: String): Array[Double] = {
    val variable = requiredVariable(dataset, name)
    val values = variable.read()
    val index = values.getIndex
    val size = variable.getSize.toInt
    val out = Array.ofDim[Double](size)
    var i = 0
    while (i < size) {
      out(i) = values.getDouble(index.set(i))
      i += 1
    }
    out
  }

  private def requiredVariable(dataset: NetcdfFile, name: String): Variable =
    Option(dataset.findVariable(name)).getOrElse(
      throw new IllegalArgumentException(s"Variable '$name' not found in $sourcePath")
    )

  private def withDataset[T](f: NetcdfFile => T): T = {
    // Open raw NetcdfFile without enhancements: enhanced mode promotes e.g. BYTE+_Unsigned to SHORT,
    // causing wrong cell type inference (uint16 instead of uint8). With raw NetcdfFile we see the raw
    // data types and handle unsigned / nodata detection ourselves.
    openNetcdfFile(path)(f)
  }
}
