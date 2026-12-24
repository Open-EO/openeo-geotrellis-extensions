package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.vector.Extent
import org.slf4j.LoggerFactory
import ucar.ma2.{InvalidRangeException, Range, Section}
import ucar.nc2.{Group, NetcdfFile, Variable}

import java.io.IOException
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._
import scala.util.matching.Regex

/**
 * Pure-JVM [[RasterSource]] for HDF4-EOS gridded datasets (such as MODIS `.hdf` products),
 * backed by UCAR NetCDF-Java (`edu.ucar:cdm-core`) and GeoTrellis [[geotrellis.util.RangeReader]].
 */
object HDF4RasterSource {
  private val logger = LoggerFactory.getLogger(getClass)

  private val metadataCache: Cache[(String, String, String), MetadataBundle] = Caffeine.newBuilder()
    .maximumSize(4096)
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  private val ModisDefaultSinusoidalRadius = 6371007.181

  private val GridBlockPattern: Regex = """(?s)GROUP=GRID_\d+(.*?)END_GROUP=GRID_\d+""".r
  private val GridNamePattern: Regex = """GridName\s*=\s*"([^"]+)"""".r
  private val XDimPattern: Regex = """XDim\s*=\s*(\d+)""".r
  private val YDimPattern: Regex = """YDim\s*=\s*(\d+)""".r
  private val UpperLeftPattern: Regex = """UpperLeft(?:Point)?Mtrs\s*=\s*\(\s*([^,\s)]+)\s*,\s*([^,\s)]+)\s*\)""".r
  private val LowerRightPattern: Regex = """LowerRight(?:Point)?Mtrs\s*=\s*\(\s*([^,\s)]+)\s*,\s*([^,\s)]+)\s*\)""".r
  private val ProjectionPattern: Regex = """Projection\s*=\s*([A-Za-z0-9_]+)""".r
  private val ProjParamsPattern: Regex = """ProjParams\s*=\s*\(([^)]+)\)""".r
  private val ZoneCodePattern: Regex = """ZoneCode\s*=\s*(-?\d+)""".r

  private[raster_source] final case class GridMetadata(
    gridName: String,
    xDim: Int,
    yDim: Int,
    upperLeftX: Double,
    upperLeftY: Double,
    lowerRightX: Double,
    lowerRightY: Double,
    projection: String,
    projParams: Array[Double],
    zoneCode: Option[Int]
  )

  private final case class MetadataBundle(
    crs: CRS,
    gridExtent: GridExtent[Long],
    cellType: CellType,
    bandCount: Int,
    noDataValue: Option[Double],
    rank: Int,
    variableFullName: String
  )

  private[raster_source] def parseStructMetadata(odlText: String, targetGridName: String): Option[GridMetadata] = {
    GridBlockPattern.findAllMatchIn(odlText).flatMap { m =>
      val block = m.group(1)
      for {
        gName <- GridNamePattern.findFirstMatchIn(block).map(_.group(1))
        if gName == targetGridName
        xDim <- XDimPattern.findFirstMatchIn(block).map(_.group(1).toInt)
        yDim <- YDimPattern.findFirstMatchIn(block).map(_.group(1).toInt)
        ul <- UpperLeftPattern.findFirstMatchIn(block)
        lr <- LowerRightPattern.findFirstMatchIn(block)
      } yield {
        val proj = ProjectionPattern.findFirstMatchIn(block).map(_.group(1)).getOrElse("GCTP_SNSOID")
        val params = ProjParamsPattern.findFirstMatchIn(block)
          .map(_.group(1).split(",").map(_.trim).filter(_.nonEmpty).map(_.toDouble))
          .getOrElse(Array.emptyDoubleArray)
        val zone = ZoneCodePattern.findFirstMatchIn(block).map(_.group(1).toInt)
        GridMetadata(
          gridName = gName,
          xDim = xDim,
          yDim = yDim,
          upperLeftX = ul.group(1).toDouble,
          upperLeftY = ul.group(2).toDouble,
          lowerRightX = lr.group(1).toDouble,
          lowerRightY = lr.group(2).toDouble,
          projection = proj,
          projParams = params,
          zoneCode = zone
        )
      }
    }.toSeq.headOption
  }

  /** Converts GCTP packed DDDMMMSSS.SS angle to decimal degrees. */
  private def gctpAngleToDegrees(packed: Double): Double = {
    if (packed == 0.0) return 0.0
    val sign = if (packed < 0) -1.0 else 1.0
    val absVal = math.abs(packed)
    val deg = math.floor(absVal / 1000000.0)
    val min = math.floor((absVal - deg * 1000000.0) / 1000.0)
    val sec = absVal - deg * 1000000.0 - min * 1000.0
    sign * (deg + min / 60.0 + sec / 3600.0)
  }

  private def buildCrs(grid: GridMetadata): CRS = {
    def param(i: Int, default: Double = 0.0): Double =
      if (i < grid.projParams.length) grid.projParams(i) else default

    grid.projection match {
      case "GCTP_SNSOID" =>
        val radius = {
          val r = param(0, ModisDefaultSinusoidalRadius)
          if (r > 0.0) r else ModisDefaultSinusoidalRadius
        }
        val lon0 = gctpAngleToDegrees(param(4))
        val fe = param(6)
        val fn = param(7)
        CRS.fromString(s"+proj=sinu +lon_0=$lon0 +x_0=$fe +y_0=$fn +R=$radius +units=m +no_defs")
      case "GCTP_GEO" =>
        LatLng
      case "GCTP_UTM" =>
        val zone = grid.zoneCode.getOrElse(1)
        if (zone >= 0) CRS.fromEpsgCode(32600 + zone) else CRS.fromEpsgCode(32700 + math.abs(zone))
      case "GCTP_PS" =>
        val radius = {
          val r = param(0, ModisDefaultSinusoidalRadius)
          if (r > 0.0) r else ModisDefaultSinusoidalRadius
        }
        val lon0 = gctpAngleToDegrees(param(4))
        val latTs = gctpAngleToDegrees(param(5))
        val lat0 = if (latTs >= 0) 90.0 else -90.0
        val fe = param(6)
        val fn = param(7)
        CRS.fromString(s"+proj=stere +lat_0=$lat0 +lat_ts=$latTs +lon_0=$lon0 +x_0=$fe +y_0=$fn +R=$radius +units=m +no_defs")
      case other =>
        logger.warn(s"Unsupported HDF-EOS GCTP projection '$other' for grid ${grid.gridName}, defaulting to MODIS Sinusoidal")
        CRS.fromString(s"+proj=sinu +lon_0=0 +x_0=0 +y_0=0 +R=$ModisDefaultSinusoidalRadius +units=m +no_defs")
    }
  }
}

case class HDF4RasterSource(
  path: String,
  gridName: String,
  variableName: String,
  override val targetCellType: Option[TargetCellType] = None
) extends RasterSource {
  import HDF4RasterSource._

  private lazy val sourcePath: String = s"HDF4_EOS:EOS_GRID:$path:$gridName:$variableName"

  @transient private lazy val baseMetadata: MetadataBundle = {
    val key = (RangeReaderUtils.normalizePath(path), gridName, variableName)
    val cached = metadataCache.getIfPresent(key)
    if (cached != null) cached
    else {
      val loaded = loadMetadata()
      metadataCache.put(key, loaded)
      loaded
    }
  }

  override def metadata: RasterMetadata = this

  override def name: SourceName = OpenEoSourcePath(sourcePath)

  override def crs: CRS = baseMetadata.crs

  override def bandCount: Int = baseMetadata.bandCount

  override def cellType: CellType = dstCellType.getOrElse(baseMetadata.cellType)

  override def gridExtent: GridExtent[Long] = baseMetadata.gridExtent

  override def resolutions: List[CellSize] = List(gridExtent.cellSize)

  override def attributes: Map[String, String] = Map("path" -> path, "grid" -> gridName, "variable" -> variableName)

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
      val tiles = requestedBands.map(band => readBand(intersection, band))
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

  private def readBand(bounds: GridBounds[Long], bandIndex: Int): Tile = {
    NetCDFRasterSource.openNetcdfFile(path) { ncFile =>
      val variable = findVariable(ncFile, baseMetadata.variableFullName)
      val rowRange = new Range(bounds.rowMin.toInt, bounds.rowMax.toInt)
      val colRange = new Range(bounds.colMin.toInt, bounds.colMax.toInt)
      val ranges =
        if (baseMetadata.rank == 3) Seq(new Range(bandIndex, bandIndex), rowRange, colRange)
        else Seq(rowRange, colRange)
      val section = new Section(ranges.asJava)

      val values = try {
        val raw = variable.read(section)
        if (baseMetadata.rank == 3) raw.reduce(0) else raw
      } catch {
        case e: InvalidRangeException =>
          throw new IOException(s"Invalid read bounds $bounds for $sourcePath", e)
      }

      NetCDFRasterSource.ma2ArrayToTile(
        values = values,
        width = bounds.width.toInt,
        height = bounds.height.toInt,
        cellType = baseMetadata.cellType,
        noDataValue = baseMetadata.noDataValue,
        flipY = false
      )
    }
  }

  private def loadMetadata(): MetadataBundle = {
    NetCDFRasterSource.openNetcdfFile(path) { ncFile =>
      val structMetadata = collectStructMetadata(ncFile)
      val grid = parseStructMetadata(structMetadata, gridName).getOrElse {
        throw new IOException(s"Could not find HDF-EOS grid '$gridName' in StructMetadata of $path")
      }

      val variable = locateVariable(ncFile, gridName, variableName)
      val rank = variable.getRank
      require(rank == 2 || rank == 3, s"Only rank-2 or rank-3 HDF4 variables are supported, got rank $rank for $sourcePath")

      val shape = variable.getShape
      val rows = shape(rank - 2).toLong
      val cols = shape(rank - 1).toLong
      val bandCount = if (rank == 3) shape(0) else 1

      val (xmin, xmax) =
        if (grid.projection == "GCTP_GEO") {
          (gctpAngleToDegrees(grid.upperLeftX), gctpAngleToDegrees(grid.lowerRightX))
        } else {
          (grid.upperLeftX, grid.lowerRightX)
        }
      val (ymin, ymax) =
        if (grid.projection == "GCTP_GEO") {
          (gctpAngleToDegrees(grid.lowerRightY), gctpAngleToDegrees(grid.upperLeftY))
        } else {
          (grid.lowerRightY, grid.upperLeftY)
        }

      val extent = Extent(math.min(xmin, xmax), math.min(ymin, ymax), math.max(xmin, xmax), math.max(ymin, ymax))
      val cellSize = CellSize(extent.width / cols.toDouble, extent.height / rows.toDouble)
      val gridExtent = GridExtent[Long](extent, cellSize)

      val noData = NetCDFRasterSource.readNumericAttribute(variable, Seq("_FillValue", "missing_value"))
      val cellType = NetCDFRasterSource.inferCellType(variable, noData, sourcePath)
      val crs = buildCrs(grid)

      MetadataBundle(crs, gridExtent, cellType, bandCount, noData, rank, variable.getFullName)
    }
  }

  private def collectStructMetadata(ncFile: NetcdfFile): String = {
    val varParts = ncFile.getVariables.asScala
      .filter(v => v.getShortName.startsWith("StructMetadata."))
      .sortBy(v => v.getShortName.stripPrefix("StructMetadata.").toIntOption.getOrElse(0))
      .map { v =>
        v.read() match {
          case arr: ucar.ma2.ArrayChar => arr.getString
          case other => other.toString
        }
      }
    if (varParts.nonEmpty) {
      varParts.mkString
    } else {
      ncFile.getGlobalAttributes.asScala
        .filter(a => a.getShortName.startsWith("StructMetadata."))
        .sortBy(a => a.getShortName.stripPrefix("StructMetadata.").toIntOption.getOrElse(0))
        .flatMap(a => Option(a.getStringValue))
        .mkString
    }
  }

  private def locateVariable(ncFile: NetcdfFile, gridName: String, varName: String): Variable = {
    val directCandidates = Seq(
      s"$gridName/Data_Fields/$varName",
      s"$gridName/$varName",
      varName
    )
    directCandidates.view
      .flatMap(name => Option(ncFile.findVariable(name)))
      .headOption
      .orElse(findVariableRecursive(ncFile.getRootGroup, gridName, varName))
      .getOrElse(throw new IllegalArgumentException(s"Variable '$varName' in grid '$gridName' not found in $path"))
  }

  private def findVariableRecursive(group: Group, gridName: String, varName: String): Option[Variable] = {
    val inMatchingGrid = group.getGroups.asScala.find(_.getShortName == gridName)
    inMatchingGrid.flatMap(findByShortName(_, varName))
      .orElse(findByShortName(group, varName))
  }

  private def findByShortName(group: Group, varName: String): Option[Variable] = {
    Option(group.findVariableLocal(varName)).orElse {
      group.getGroups.asScala.view.flatMap(findByShortName(_, varName)).headOption
    }
  }

  private def findVariable(ncFile: NetcdfFile, fullName: String): Variable =
    Option(ncFile.findVariable(fullName))
      .orElse(findByShortName(ncFile.getRootGroup, variableName))
      .getOrElse(throw new IllegalArgumentException(s"Variable '$fullName' not found in $path"))
}
