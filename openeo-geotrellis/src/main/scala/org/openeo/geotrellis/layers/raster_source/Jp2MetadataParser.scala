package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.reader.GeoTiffReader
import geotrellis.util.RangeReader
import geotrellis.vector.Extent
import org.slf4j.LoggerFactory

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.Arrays
import java.util.concurrent.TimeUnit
import scala.xml.{Elem, XML}

/**
 * Pure-JVM parser for JPEG2000 (JP2 / J2K) headers, georeferencing boxes (GMLJP2 and GeoJP2 UUID),
 * and codestream SIZ/COD markers.
 *
 * Only reads the leading header bytes from a [[RangeReader]], avoiding full file downloads or native
 * decoder calls for metadata queries.
 */
object Jp2MetadataParser {
  private val logger = LoggerFactory.getLogger(getClass)

  private val Jp2Signature = Array[Byte](0x00, 0x00, 0x00, 0x0C, 0x6A, 0x50, 0x20, 0x20, 0x0D, 0x0A, 0x87.toByte, 0x0A)
  private val GeoJp2Uuid = Array[Byte](
    0xB1.toByte, 0x4B, 0xF8.toByte, 0xBD.toByte,
    0x08, 0x3D, 0x4B, 0x43,
    0xA5.toByte, 0xAE.toByte, 0x8C.toByte, 0xD7.toByte,
    0xD5.toByte, 0xA6.toByte, 0xCE.toByte, 0x03
  )

  private val EpsgPattern = """(?i)(?:EPSG(?:::+|/))(\d+)""".r

  private val metadataCache: Cache[String, Jp2Metadata] = Caffeine.newBuilder()
    .maximumSize(4096)
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  final case class Jp2Metadata(
    width: Int,
    height: Int,
    bandCount: Int,
    precision: Int,
    signed: Boolean,
    numDecompLevels: Int,
    crs: CRS,
    gridExtent: GridExtent[Long],
    isRawCodestream: Boolean,
    imageX0: Int = 0,
    imageY0: Int = 0,
    tileWidth: Int = 0,
    tileHeight: Int = 0,
    tileX0: Int = 0,
    tileY0: Int = 0
  ) {
    def numTilesX: Int =
      if (tileWidth <= 0) 1
      else ((imageX0.toLong + width.toLong - tileX0.toLong + tileWidth.toLong - 1L) / tileWidth.toLong).toInt.max(1)

    def numTilesY: Int =
      if (tileHeight <= 0) 1
      else ((imageY0.toLong + height.toLong - tileY0.toLong + tileHeight.toLong - 1L) / tileHeight.toLong).toInt.max(1)

    def isTiledForCaching: Boolean =
      (numTilesX.toLong * numTilesY.toLong > 1L) &&
        tileWidth > 0 && tileHeight > 0 &&
        tileWidth <= 2048 && tileHeight <= 2048 &&
        imageX0 == 0 && imageY0 == 0 && tileX0 == 0 && tileY0 == 0

    def tileBoundsAtReduce(tx: Int, ty: Int, reduceFactor: Int): GridBounds[Long] = {
      val factor = 1L << reduceFactor
      val x0 = tx.toLong * tileWidth.toLong
      val y0 = ty.toLong * tileHeight.toLong
      val x1 = math.min(width.toLong, (tx.toLong + 1L) * tileWidth.toLong)
      val y1 = math.min(height.toLong, (ty.toLong + 1L) * tileHeight.toLong)
      val colMin = (x0 + factor - 1L) / factor
      val rowMin = (y0 + factor - 1L) / factor
      val colMax = ((x1 + factor - 1L) / factor) - 1L
      val rowMax = ((y1 + factor - 1L) / factor) - 1L
      GridBounds[Long](colMin, rowMin, math.max(colMin, colMax), math.max(rowMin, rowMax))
    }

    def cellType: CellType = {
      if (precision <= 8) {
        if (signed) ByteCellType else UByteCellType
      } else if (precision <= 16) {
        if (signed) ShortCellType else UShortCellType
      } else {
        IntCellType
      }
    }

    def overviewGridExtent(reduceFactor: Int): GridExtent[Long] = {
      if (reduceFactor <= 0) gridExtent
      else {
        val factor = 1 << reduceFactor
        val ovrCols = ((width.toLong + factor - 1L) / factor).max(1L)
        val ovrRows = ((height.toLong + factor - 1L) / factor).max(1L)
        val ovrCellWidth = gridExtent.extent.width / ovrCols.toDouble
        val ovrCellHeight = gridExtent.extent.height / ovrRows.toDouble
        GridExtent[Long](gridExtent.extent, CellSize(ovrCellWidth, ovrCellHeight))
      }
    }

    def resolutions: List[CellSize] =
      (0 to numDecompLevels).map(r => overviewGridExtent(r).cellSize).toList
  }

  private[raster_source] final case class GeoReference(crs: CRS, gridExtent: GridExtent[Long])
  private final case class CodestreamHeader(
    width: Int,
    height: Int,
    bandCount: Int,
    precision: Int,
    signed: Boolean,
    numDecompLevels: Int,
    imageX0: Int,
    imageY0: Int,
    tileWidth: Int,
    tileHeight: Int,
    tileX0: Int,
    tileY0: Int
  )

  def parse(rangeReader: RangeReader, location: String): Jp2Metadata = {
    val cached = metadataCache.getIfPresent(location)
    if (cached != null) return cached
    val parsed = parseUncached(rangeReader, location)
    metadataCache.put(location, parsed)
    parsed
  }

  private def parseUncached(rangeReader: RangeReader, location: String): Jp2Metadata = {
    val fileLength = rangeReader.totalLength
    if (fileLength < 12) {
      throw new IOException(s"JPEG2000 file too small ($fileLength bytes): $location")
    }

    val probeLen = math.min(fileLength, 16L).toInt
    val probe = rangeReader.readRange(0L, probeLen)

    val isJp2 = probe.length >= 12 && Arrays.equals(probe.slice(0, 12), Jp2Signature)
    val isJ2k = probe.length >= 2 && probe(0) == 0xFF.toByte && probe(1) == 0x4F.toByte

    if (!isJp2 && !isJ2k) {
      throw new IOException(s"Not a valid JP2 or J2K file: $location")
    }

    if (isJ2k) {
      val headerBytes = rangeReader.readRange(0L, math.min(fileLength, 8192L).toInt)
      val cs = parseCodestreamMainHeader(headerBytes, location)
      val defaultExtent = GridExtent[Long](Extent(0.0, 0.0, cs.width.toDouble, cs.height.toDouble), CellSize(1.0, 1.0))
      return Jp2Metadata(
        width = cs.width,
        height = cs.height,
        bandCount = cs.bandCount,
        precision = cs.precision,
        signed = cs.signed,
        numDecompLevels = cs.numDecompLevels,
        crs = LatLng,
        gridExtent = defaultExtent,
        isRawCodestream = true,
        imageX0 = cs.imageX0,
        imageY0 = cs.imageY0,
        tileWidth = cs.tileWidth,
        tileHeight = cs.tileHeight,
        tileX0 = cs.tileX0,
        tileY0 = cs.tileY0
      )
    }

    var ihdrWidth = -1
    var ihdrHeight = -1
    var ihdrComps = -1
    var ihdrPrec = -1
    var ihdrSigned = false
    var geoRef: Option[GeoReference] = None
    var codestreamOffset = -1L

    var pos = 0L
    while (pos + 8L <= fileLength) {
      val boxHeader = rangeReader.readRange(pos, math.min(16L, fileLength - pos).toInt)
      val (boxLen, boxType, headerSize) = decodeBoxHeader(boxHeader, fileLength - pos)
      if (boxLen < headerSize || pos + boxLen > fileLength) {
        pos = fileLength
      } else {
        val payloadOffset = pos + headerSize
        val payloadLen = boxLen - headerSize

        boxType match {
          case "jp2h" =>
            val jp2hBytes = readBounded(rangeReader, payloadOffset, payloadLen, maxBytes = 1024 * 1024)
            parseJp2HeaderBox(jp2hBytes).foreach { case (w, h, c, p, s) =>
              ihdrWidth = w
              ihdrHeight = h
              ihdrComps = c
              ihdrPrec = p
              ihdrSigned = s
            }

          case "asoc" if geoRef.isEmpty =>
            val asocBytes = readBounded(rangeReader, payloadOffset, payloadLen, maxBytes = 2 * 1024 * 1024)
            geoRef = extractGmlFromBoxContainer(asocBytes, ihdrWidth, ihdrHeight)

          case "xml " if geoRef.isEmpty =>
            val xmlBytes = readBounded(rangeReader, payloadOffset, payloadLen, maxBytes = 2 * 1024 * 1024)
            geoRef = parseGmlJp2Xml(new String(xmlBytes, StandardCharsets.UTF_8), ihdrWidth, ihdrHeight)

          case "uuid" if geoRef.isEmpty && payloadLen > 16L =>
            val uuidBytes = rangeReader.readRange(payloadOffset, 16)
            if (Arrays.equals(uuidBytes, GeoJp2Uuid)) {
              val tiffBytes = readBounded(rangeReader, payloadOffset + 16L, payloadLen - 16L, maxBytes = 4 * 1024 * 1024)
              geoRef = parseGeoJp2Tiff(tiffBytes, ihdrWidth, ihdrHeight)
            }

          case "jp2c" if codestreamOffset < 0L =>
            codestreamOffset = payloadOffset

          case _ =>
        }

        if (boxLen <= 0L) pos = fileLength else pos += boxLen
      }
    }

    val csHeaderOpt =
      if (codestreamOffset >= 0L) {
        val toRead = math.min(fileLength - codestreamOffset, 8192L).toInt
        val csBytes = rangeReader.readRange(codestreamOffset, toRead)
        Some(parseCodestreamMainHeader(csBytes, location))
      } else None

    val width = csHeaderOpt.map(_.width).getOrElse(ihdrWidth)
    val height = csHeaderOpt.map(_.height).getOrElse(ihdrHeight)
    val bandCount = csHeaderOpt.map(_.bandCount).getOrElse(ihdrComps)
    val precision = csHeaderOpt.map(_.precision).getOrElse(ihdrPrec)
    val signed = csHeaderOpt.map(_.signed).getOrElse(ihdrSigned)
    val numDecompLevels = csHeaderOpt.map(_.numDecompLevels).getOrElse(0)

    if (width <= 0 || height <= 0 || bandCount <= 0) {
      throw new IOException(s"Could not determine JP2 image dimensions for $location")
    }

    val resolvedGeo = geoRef.getOrElse {
      logger.warn(s"No GMLJP2 or GeoJP2 georeferencing found in $location; using pixel grid.")
      GeoReference(LatLng, GridExtent[Long](Extent(0.0, 0.0, width.toDouble, height.toDouble), CellSize(1.0, 1.0)))
    }

    // Reconcile grid dimensions with actual image dimensions in case GML/GeoJP2 metadata had only origin+cellSize
    val finalGridExtent =
      if (resolvedGeo.gridExtent.cols == width.toLong && resolvedGeo.gridExtent.rows == height.toLong) {
        resolvedGeo.gridExtent
      } else {
        val cs = resolvedGeo.gridExtent.cellSize
        val ext = resolvedGeo.gridExtent.extent
        GridExtent[Long](Extent(ext.xmin, ext.ymax - height * cs.height, ext.xmin + width * cs.width, ext.ymax), cs)
      }

    Jp2Metadata(
      width = width,
      height = height,
      bandCount = bandCount,
      precision = if (precision > 0) precision else 8,
      signed = signed,
      numDecompLevels = numDecompLevels,
      crs = resolvedGeo.crs,
      gridExtent = finalGridExtent,
      isRawCodestream = false,
      imageX0 = csHeaderOpt.map(_.imageX0).getOrElse(0),
      imageY0 = csHeaderOpt.map(_.imageY0).getOrElse(0),
      tileWidth = csHeaderOpt.map(_.tileWidth).getOrElse(0),
      tileHeight = csHeaderOpt.map(_.tileHeight).getOrElse(0),
      tileX0 = csHeaderOpt.map(_.tileX0).getOrElse(0),
      tileY0 = csHeaderOpt.map(_.tileY0).getOrElse(0)
    )
  }

  private def readBounded(rr: RangeReader, offset: Long, length: Long, maxBytes: Int): Array[Byte] = {
    val clamped = math.min(length, maxBytes.toLong).toInt
    if (clamped <= 0) Array.emptyByteArray else rr.readRange(offset, clamped)
  }

  private def decodeBoxHeader(bytes: Array[Byte], remaining: Long): (Long, String, Int) = {
    val bb = ByteBuffer.wrap(bytes)
    val lbox = Integer.toUnsignedLong(bb.getInt())
    val tboxBytes = new Array[Byte](4)
    bb.get(tboxBytes)
    val tbox = new String(tboxBytes, StandardCharsets.ISO_8859_1)
    if (lbox == 1L && bytes.length >= 16) {
      val xlbox = bb.getLong()
      (xlbox, tbox, 16)
    } else if (lbox == 0L) {
      (remaining, tbox, 8)
    } else {
      (lbox, tbox, 8)
    }
  }

  private def parseJp2HeaderBox(bytes: Array[Byte]): Option[(Int, Int, Int, Int, Boolean)] = {
    var pos = 0
    while (pos + 8 <= bytes.length) {
      val (boxLen, boxType, headerSize) = decodeBoxHeader(bytes.slice(pos, math.min(bytes.length, pos + 16)), (bytes.length - pos).toLong)
      if (boxLen < headerSize || pos + boxLen > bytes.length) return None
      if (boxType == "ihdr" && boxLen - headerSize >= 14) {
        val bb = ByteBuffer.wrap(bytes, pos + headerSize, 14)
        val height = bb.getInt()
        val width = bb.getInt()
        val numComps = bb.getShort() & 0xFFFF
        val bpc = bb.get() & 0xFF
        val (prec, signed) =
          if (bpc == 0xFF) (-1, false)
          else ((bpc & 0x7F) + 1, (bpc & 0x80) != 0)
        return Some((width, height, numComps, prec, signed))
      }
      pos += boxLen.toInt
    }
    None
  }

  private def extractGmlFromBoxContainer(bytes: Array[Byte], width: Int, height: Int): Option[GeoReference] = {
    var pos = 0
    while (pos + 8 <= bytes.length) {
      val (boxLen, boxType, headerSize) = decodeBoxHeader(bytes.slice(pos, math.min(bytes.length, pos + 16)), (bytes.length - pos).toLong)
      if (boxLen < headerSize || pos + boxLen > bytes.length) return None
      val payloadStart = pos + headerSize
      val payloadLen = (boxLen - headerSize).toInt
      val found = boxType match {
        case "asoc" =>
          extractGmlFromBoxContainer(bytes.slice(payloadStart, payloadStart + payloadLen), width, height)
        case "xml " =>
          parseGmlJp2Xml(new String(bytes, payloadStart, payloadLen, StandardCharsets.UTF_8), width, height)
        case _ =>
          None
      }
      if (found.isDefined) return found
      pos += boxLen.toInt
    }
    None
  }

  private[raster_source] def parseGmlJp2Xml(xmlText: String, width: Int, height: Int): Option[GeoReference] = {
    val trimmed = xmlText.trim
    if (!trimmed.contains("RectifiedGrid")) return None
    try {
      val root: Elem = XML.loadString(trimmed)
      val rectifiedGrids = root \\ "RectifiedGrid"
      val grid = rectifiedGrids.headOption.getOrElse(return None)

      val originNode = (grid \\ "origin" \\ "Point").headOption.orElse((grid \\ "origin").headOption)
      val posText = originNode.flatMap(n => (n \\ "pos").headOption.map(_.text.trim)).getOrElse(return None)
      val originCoords = posText.split("\\s+").filter(_.nonEmpty).map(_.toDouble)
      if (originCoords.length < 2) return None

      val offsetVectors = (grid \\ "offsetVector").map(_.text.trim.split("\\s+").filter(_.nonEmpty).map(_.toDouble)).filter(_.length >= 2)
      if (offsetVectors.length < 2) return None

      val srsName = originNode.flatMap(_.attribute("srsName").map(_.text))
        .orElse((grid \\ "offsetVector").headOption.flatMap(_.attribute("srsName").map(_.text)))
        .orElse(grid.attribute("srsName").map(_.text))
        .getOrElse("")

      val crs = parseSrsName(srsName).getOrElse {
        logger.warn(s"Could not parse GMLJP2 srsName '$srsName', defaulting to EPSG:4326")
        LatLng
      }

      val (lowX, lowY, highX, highY) = {
        val lowOpt = (grid \\ "GridEnvelope" \\ "low").headOption.map(_.text.trim.split("\\s+").filter(_.nonEmpty).map(_.toInt))
        val highOpt = (grid \\ "GridEnvelope" \\ "high").headOption.map(_.text.trim.split("\\s+").filter(_.nonEmpty).map(_.toInt))
        (lowOpt, highOpt) match {
          case (Some(l), Some(h)) if l.length >= 2 && h.length >= 2 => (l(0), l(1), h(0), h(1))
          case _ => (0, 0, math.max(0, width - 1), math.max(0, height - 1))
        }
      }

      val cols = if (width > 0) width else (highX - lowX + 1)
      val rows = if (height > 0) height else (highY - lowY + 1)

      val v1 = offsetVectors(0)
      val v2 = offsetVectors(1)

      // Handle geographic EPSG URN axis order (lat, lon) where v1 is along axis 0 (lat/north-south) and v2 along axis 1 (lon/east-west)
      val isAxisSwapped = crs.isGeographic && srsName.toLowerCase.contains("urn:ogc:def:crs:epsg") &&
        math.abs(v1(0)) < math.abs(v1(1)) && math.abs(v2(0)) > math.abs(v2(1))

      val (originX, originY, dx, rx, ry, dy) =
        if (isAxisSwapped) {
          (originCoords(1), originCoords(0), v1(1), v1(0), v2(1), v2(0))
        } else {
          (originCoords(0), originCoords(1), v1(0), v1(1), v2(0), v2(1))
        }

      // GMLJP2 RectifiedGrid origin is the center of pixel (0, 0); convert to outer upper-left corner.
      val ulx = originX - dx / 2.0 - ry / 2.0
      val uly = originY - rx / 2.0 - dy / 2.0
      val cellWidth = math.abs(dx)
      val cellHeight = math.abs(dy)
      if (cellWidth <= 0.0 || cellHeight <= 0.0) return None

      val xmin = if (dx >= 0) ulx else ulx + cols * dx
      val xmax = if (dx >= 0) ulx + cols * dx else ulx
      val ymax = if (dy <= 0) uly else uly + rows * dy
      val ymin = if (dy <= 0) uly + rows * dy else uly

      Some(GeoReference(crs, GridExtent[Long](Extent(xmin, ymin, xmax, ymax), CellSize(cellWidth, cellHeight))))
    } catch {
      case e: Exception =>
        logger.warn(s"Failed to parse GMLJP2 XML: ${e.getMessage}")
        None
    }
  }

  private def parseSrsName(srsName: String): Option[CRS] = {
    if (srsName == null || srsName.isEmpty) return None
    srsName match {
      case EpsgPattern(code) =>
        Some(CRS.fromEpsgCode(code.toInt))
      case _ =>
        EpsgPattern.findFirstMatchIn(srsName).map(m => CRS.fromEpsgCode(m.group(1).toInt))
          .orElse(scala.util.Try(CRS.fromString(srsName)).toOption)
    }
  }

  private def parseGeoJp2Tiff(tiffBytes: Array[Byte], width: Int, height: Int): Option[GeoReference] = {
    try {
      val tiff = GeoTiffReader.readSingleband(tiffBytes, streaming = true)
      val extent = tiff.extent
      val crs = tiff.crs
      val cols = if (width > 0) width else tiff.rasterExtent.cols
      val rows = if (height > 0) height else tiff.rasterExtent.rows
      val cellWidth =
        if (tiff.rasterExtent.cols == cols) tiff.rasterExtent.cellwidth
        else extent.width / cols.toDouble
      val cellHeight =
        if (tiff.rasterExtent.rows == rows) tiff.rasterExtent.cellheight
        else extent.height / rows.toDouble
      val fullExtent =
        if (tiff.rasterExtent.cols == cols && tiff.rasterExtent.rows == rows) extent
        else Extent(extent.xmin, extent.ymax - rows * cellHeight, extent.xmin + cols * cellWidth, extent.ymax)
      Some(GeoReference(crs, GridExtent[Long](fullExtent, CellSize(cellWidth, cellHeight))))
    } catch {
      case e: Exception =>
        logger.warn(s"Failed to parse GeoJP2 UUID GeoTIFF box: ${e.getMessage}")
        None
    }
  }

  private def parseCodestreamMainHeader(bytes: Array[Byte], location: String): CodestreamHeader = {
    if (bytes.length < 4 || bytes(0) != 0xFF.toByte || bytes(1) != 0x4F.toByte) {
      throw new IOException(s"Invalid JPEG2000 codestream SOC marker in $location")
    }
    var pos = 2
    var width = -1
    var height = -1
    var bandCount = -1
    var precision = -1
    var signed = false
    var numDecompLevels = 0
    var imageX0 = 0
    var imageY0 = 0
    var tileWidth = 0
    var tileHeight = 0
    var tileX0 = 0
    var tileY0 = 0

    while (pos + 2 <= bytes.length) {
      val marker = ((bytes(pos) & 0xFF) << 8) | (bytes(pos + 1) & 0xFF)
      pos += 2
      if (marker == 0xFF90 || marker == 0xFF93 || marker == 0xFFD9) {
        // SOT, SOD, or EOC: main header ended
        return CodestreamHeader(width, height, bandCount, precision, signed, numDecompLevels, imageX0, imageY0, tileWidth, tileHeight, tileX0, tileY0)
      }
      if ((marker & 0xFF00) != 0xFF00 || pos + 2 > bytes.length) {
        return CodestreamHeader(width, height, bandCount, precision, signed, numDecompLevels, imageX0, imageY0, tileWidth, tileHeight, tileX0, tileY0)
      }
      val segLen = ((bytes(pos) & 0xFF) << 8) | (bytes(pos + 1) & 0xFF)
      if (segLen < 2 || pos + segLen > bytes.length) {
        return CodestreamHeader(width, height, bandCount, precision, signed, numDecompLevels, imageX0, imageY0, tileWidth, tileHeight, tileX0, tileY0)
      }
      val segStart = pos + 2
      marker match {
        case 0xFF51 if segLen >= 38 => // SIZ
          val bb = ByteBuffer.wrap(bytes, segStart, segLen - 2)
          bb.getShort() // Rsiz
          val xsiz = bb.getInt()
          val ysiz = bb.getInt()
          val xosiz = bb.getInt()
          val yosiz = bb.getInt()
          val xtsiz = bb.getInt()
          val ytsiz = bb.getInt()
          val xtosiz = bb.getInt()
          val ytosiz = bb.getInt()
          val csiz = bb.getShort() & 0xFFFF
          width = xsiz - xosiz
          height = ysiz - yosiz
          imageX0 = xosiz
          imageY0 = yosiz
          tileWidth = xtsiz
          tileHeight = ytsiz
          tileX0 = xtosiz
          tileY0 = ytosiz
          bandCount = csiz
          if (bb.remaining() >= 3) {
            val ssiz = bb.get() & 0xFF
            precision = (ssiz & 0x7F) + 1
            signed = (ssiz & 0x80) != 0
          }

        case 0xFF52 if segLen >= 8 => // COD
          // Payload layout: Scod (1), SGcod: Prog (1), NumLayers (2), MCT (1), SPcod: NumDecompLevels (1)
          numDecompLevels = bytes(segStart + 5) & 0xFF

        case _ =>
      }
      pos += segLen
    }

    CodestreamHeader(width, height, bandCount, precision, signed, numDecompLevels, imageX0, imageY0, tileWidth, tileHeight, tileX0, tileY0)
  }
}
