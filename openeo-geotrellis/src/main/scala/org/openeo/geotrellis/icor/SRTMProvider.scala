package org.openeo.geotrellis.icor

import geotrellis.layer.{LayoutDefinition, SpaceTimeKey}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.reproject.{RasterRegionReproject, Reproject}
import geotrellis.raster.resample.NearestNeighbor
import geotrellis.raster.{CellSize, FloatConstantNoDataCellType, MultibandTile, Raster, RasterExtent, ShortArrayTile, ShortUserDefinedNoDataCellType, Tile}
import geotrellis.vector.Extent
import org.openeo.geotrellis.GeneralUtils.safeConvert

import java.io.{ByteArrayInputStream, IOException}
import java.nio.file.{Files, Paths}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.zip.ZipInputStream
import scala.collection.mutable.ListBuffer
import scala.util.matching.Regex

object SRTMProvider {

  private val HgtTilePattern: Regex = """([NS])(\d{2})([EW])(\d{3})""".r
  private val SrtmNoData: Short = -32768

  def findFiles(basePath: String, tileExtent: Extent, tileCRS: CRS): List[String] = {
    val projExtent = tileExtent.reproject(tileCRS, LatLng)
    val fileList = ListBuffer[String]()
    for (x <- projExtent.xmin.floor.toInt to projExtent.xmax.floor.toInt; y <- projExtent.ymin.floor.toInt to projExtent.ymax.floor.toInt) {
      val latPart = if (y < 0) "S%02d".format(-y - 1) else "N%02d".format(y)
      val lonPart = if (x < 0) "W%03d".format(-x - 1) else "E%03d".format(x)
      val ifile = latPart + lonPart
      fileList += Paths.get(basePath, ifile + ".SRTMGL1.hgt.zip", ifile + ".hgt").toString
    }
    fileList.toList
  }

  /**
   * Reads a raw SRTM `.hgt` file (either standalone or addressed as `<archive>.zip/<entry>.hgt`)
   * into a georeferenced EPSG:4326 [[Raster]].
   */
  private[icor] def readHgtRaster(path: String): Option[Raster[Tile]] = {
    val bytesOpt = readHgtBytes(path)
    bytesOpt.map { bytes =>
      val sampleCount = bytes.length / 2
      val size = math.round(math.sqrt(sampleCount.toDouble)).toInt
      if (size * size * 2 != bytes.length || size < 2) {
        throw new IOException(s"Unexpected SRTM HGT size (${bytes.length} bytes) in $path")
      }

      val (lat, lon) = parseTileOrigin(path)
      val step = 1.0 / (size - 1).toDouble
      val halfStep = step / 2.0
      val extent = Extent(
        lon.toDouble - halfStep,
        lat.toDouble - halfStep,
        (lon + 1).toDouble + halfStep,
        (lat + 1).toDouble + halfStep
      )

      val bb = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN)
      val shorts = new Array[Short](sampleCount)
      bb.asShortBuffer().get(shorts)
      val tile = ShortArrayTile(shorts, size, size, ShortUserDefinedNoDataCellType(SrtmNoData))
      Raster(tile, extent)
    }
  }

  private def readHgtBytes(path: String): Option[Array[Byte]] = {
    val zipMarker = ".zip/"
    val zipIdx = path.toLowerCase.indexOf(zipMarker)
    if (zipIdx >= 0) {
      val zipPath = Paths.get(path.substring(0, zipIdx + 4))
      val entryName = path.substring(zipIdx + zipMarker.length)
      if (!Files.exists(zipPath)) return None
      val zis = new ZipInputStream(new ByteArrayInputStream(Files.readAllBytes(zipPath)))
      try {
        var entry = zis.getNextEntry
        while (entry != null) {
          if (!entry.isDirectory && (entry.getName == entryName || entry.getName.endsWith("/" + entryName) || entry.getName.toLowerCase.endsWith(".hgt"))) {
            return Some(zis.readAllBytes())
          }
          entry = zis.getNextEntry
        }
        None
      } finally {
        zis.close()
      }
    } else {
      val filePath = Paths.get(path)
      if (!Files.exists(filePath)) None
      else if (path.toLowerCase.endsWith(".zip")) {
        val zis = new ZipInputStream(new ByteArrayInputStream(Files.readAllBytes(filePath)))
        try {
          var entry = zis.getNextEntry
          while (entry != null) {
            if (!entry.isDirectory && entry.getName.toLowerCase.endsWith(".hgt")) {
              return Some(zis.readAllBytes())
            }
            entry = zis.getNextEntry
          }
          None
        } finally {
          zis.close()
        }
      } else {
        Some(Files.readAllBytes(filePath))
      }
    }
  }

  private def parseTileOrigin(path: String): (Int, Int) = {
    val fileName = Paths.get(path).getFileName.toString
    HgtTilePattern.findFirstMatchIn(fileName) match {
      case Some(m) =>
        val latAbs = m.group(2).toInt
        val lonAbs = m.group(4).toInt
        val lat = if (m.group(1) == "S") -latAbs else latAbs
        val lon = if (m.group(3) == "W") -lonAbs else lonAbs
        (lat, lon)
      case None =>
        throw new IllegalArgumentException(s"Cannot determine SRTM tile coordinates from filename: $path")
    }
  }

}

class SRTMProvider(basePath: String = "/eodata/auxdata/SRTMGL1/dem") extends ElevationProvider {

  import SRTMProvider._

  def compute(key: SpaceTimeKey, targetCRS: CRS, layoutDefinition: LayoutDefinition): Tile = {

    // find the files that overlap with extent of the key
    val targetExtent = layoutDefinition.mapTransform.apply(key)
    val files = findFiles(basePath, targetExtent, targetCRS)
    val targetRasterExtent = RasterExtent(targetExtent, layoutDefinition.tileCols, layoutDefinition.tileRows)

    val rasters = files.flatMap { file =>
      readHgtRaster(file).map { hgtRaster =>
        val rr = implicitly[RasterRegionReproject[MultibandTile]]
        rr.regionReproject(
          Raster(MultibandTile(hgtRaster.tile), hgtRaster.extent),
          LatLng,
          targetCRS,
          targetRasterExtent,
          targetExtent.toPolygon(),
          NearestNeighbor,
          0.0
        )
      }
    }

    // merge portions coming from the different files
    val mergedRasters = rasters.reduceLeft(
      (a, b) => a.merge(b)
    )

    // convert to km and extract the tile
    safeConvert(mergedRasters.tile.band(0), FloatConstantNoDataCellType).localMultiply(0.001)
  }

}
