package org.openeo.geotrellis

import ar.com.hjg.pngj.{ImageInfo, ImageLineHelper, ImageLineInt, PngWriter}
import geotrellis.layer.SpatialKey
import geotrellis.raster.render.RGBA
import geotrellis.raster.{MultibandTile, UByteCellType}
import geotrellis.spark._
import geotrellis.vector.{Extent, ProjectedExtent}
import org.apache.commons.io.FilenameUtils
import org.apache.spark.rdd.RDD
import org.openeo.geotrellis.GeneralUtils.fixBboxLargerThanWorld
import org.openeo.geotrellis.creo.CreoS3Utils.uploadToS3
import org.openeo.geotrellis.geotiff.SRDD
import org.openeo.geotrellis.stac.{Asset, Item, MediaType}

import java.io.File
import java.nio.file.{Files, Paths}
import java.util.Collections

package object png {
  private final val PngCellType = UByteCellType

  private[png] def saveStitchedInternal(srdd: SRDD, path: String, cropBounds: Extent, options: PngOptions): String = {
    val tilesByRow: RDD[(Int, Iterable[(SpatialKey, MultibandTile)])] = Option(cropBounds).foldLeft(srdd)(_ crop _)
        .groupBy(t=> t._1.row, srdd.partitioner.map(_.numPartitions).getOrElse(10))

    val scanLinesByRow = tilesByRow
      .mapValues(toScanLines)

    val cached = scanLinesByRow
      .sortByKey()
      .values
      .cache()
    cached.name = s"PNG-RDD ${path}"
    val scanLines = cached
      .toLocalIterator.flatten

    val materialized = scanLines.toArray

    cached.unpersist(blocking = false)

    val isIndexed = options != null && options.colorMap.isDefined
    val combinedImageInfo = {
      val src = materialized.head.imgInfo
      new ImageInfo(src.cols, materialized.length, src.bitDepth, src.alpha, src.greyscale && !isIndexed, src.greyscale && isIndexed)
    }

    val s3Path = path.toLowerCase.startsWith("s3:")

    val localPath = if (s3Path) Files.createTempFile(null, null) else Paths.get(path)

    try {
      val pngWriter = new PngWriter(localPath.toFile, combinedImageInfo)
      try {
        if (combinedImageInfo.indexed) {
          val colorMap = options.colorMap.get
          val paletteChunk = pngWriter.getMetadata.createPLTEChunk
          paletteChunk.setNentries(colorMap.colors.size)

          for ((color, entry) <- colorMap.colors.zipWithIndex) {
            val rgb = RGBA(color)
            paletteChunk.setEntry(entry, rgb.red, rgb.green, rgb.blue)
          }
        }

        materialized foreach pngWriter.writeRow
        pngWriter.end()

        if (s3Path) {
          val correctS3Path = path.replaceFirst("(?i)s3:/(?!/)", "s3://")
          uploadToS3(localPath, correctS3Path)
        } else path
      } finally pngWriter.close()
    } finally if (s3Path) Files.delete(localPath)
  }

  private[png] def saveStitchedInternal(srdd: SRDD, path: String, options: PngOptions): Unit = saveStitchedInternal(srdd, path, cropBounds = null, options)
  private[png] def saveStitchedInternal(srdd: SRDD, path: String, cropBounds: Extent): Unit = saveStitchedInternal(srdd, path, cropBounds, options=null)
  private[png] def saveStitchedInternal(srdd: SRDD, path: String): Unit = saveStitchedInternal(srdd, path, cropBounds = null)

  /** Saves the PNG and describes the written file as a STAC item. `cropBounds` can be null. */
  def saveStitched(srdd: SRDD, path: String, cropBounds: Extent, options: PngOptions): Item = {
    val finalPath = saveStitchedInternal(srdd, path, cropBounds, options)
    val extent = Option(cropBounds).flatMap(_.intersection(srdd.metadata.extent)).getOrElse(srdd.metadata.extent)
    val asset = Asset(finalPath, PngCellType, MediaType.Png)
    Item(id = FilenameUtils.getBaseName(finalPath), datetime = null,
      projectedExtent = ProjectedExtent(fixBboxLargerThanWorld(extent, srdd.metadata.crs), srdd.metadata.crs),
      assets = Collections.singletonMap("openEO", asset),
      startDatetime = Option(options).map(_.startDatetime).orNull, endDatetime = Option(options).map(_.endDatetime).orNull)
  }

  private def toScanLines(horizontalTiles: Iterable[(SpatialKey, MultibandTile)]): Iterable[ImageLineInt] = {
    // TODO: doesn't support missing SpatialKeys (think sparse polygons), use
    //  geotrellis.layer.stitch.SpatialTileLayoutCollectionStitchMethods.sparseStitch instead
    val stitched = horizontalTiles
      .toSeq
      .stitch()
      .convert(PngCellType)

    val bitsPerChannel = 8
    val alpha = false
    val grayscale = stitched.bandCount < 3
    val indexed = false
    val imageInfo = new ImageInfo(stitched.cols, stitched.rows, bitsPerChannel, alpha, grayscale, indexed)

    def toImageLine(row: Int): ImageLineInt = {
      val line = new ImageLineInt(imageInfo)

      for (col <- 0 until stitched.cols) {
        if (grayscale) {
          val v = stitched.band(0).get(col, row)
          line.getScanline()(col) = v
        } else {
          val r = stitched.band(0).get(col, row)
          val g = stitched.band(1).get(col, row)
          val b = stitched.band(2).get(col, row)

          ImageLineHelper.setPixelRGB8(line, col, r, g, b)
        }
      }

      line
    }

    (0 until stitched.rows) map toImageLine
  }

  implicit class MultibandTilePngOutputMethods(spatialLayer: MultibandTileLayerRDD[SpatialKey]) {
    def writePng(path: String, bbox: ProjectedExtent = null): Unit =
      saveStitchedInternal(spatialLayer, path, if (bbox == null) null else bbox.reproject(spatialLayer.metadata.crs))
  }
}
