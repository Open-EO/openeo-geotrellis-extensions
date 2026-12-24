package org.openeo.geotrellis.layers.raster_source

import geotrellis.util.RangeReader
import ucar.unidata.io.RandomAccessFile

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.WritableByteChannel

/**
 * [[ucar.unidata.io.RandomAccessFile]] backed by a GeoTrellis [[RangeReader]].
 *
 * Allows UCAR NetCDF-Java (`cdm-core`) to read NetCDF and HDF4 files over S3, HTTP/HTTPS,
 * Planetary Computer SAS URLs, and local files via the registered `RangeReaderProvider` chain.
 */
class RangeReaderRandomAccessFile(
  rangeReader: RangeReader,
  fileLocation: String,
  bufferSize: Int = RangeReaderRandomAccessFile.DefaultBufferSize
) extends RandomAccessFile(bufferSize) {

  this.location = fileLocation
  this.readonly = true

  private lazy val totalLength: Long = rangeReader.totalLength

  override def length(): Long = totalLength

  override protected def read_(pos: Long, buff: Array[Byte], offset: Int, len: Int): Int = {
    if (len <= 0) return 0
    if (pos < 0) throw new IOException(s"Negative read position $pos for $location")
    val fileLen = totalLength
    if (pos >= fileLen) return 0

    val toRead = math.min(len.toLong, fileLen - pos).toInt
    if (toRead <= 0) return 0

    try {
      val bytes = rangeReader.readRange(pos, toRead)
      val copied = math.min(bytes.length, toRead)
      System.arraycopy(bytes, 0, buff, offset, copied)
      copied
    } catch {
      case e: IOException => throw e
      case e: Exception => throw new IOException(s"Failed reading [$pos, ${pos + toRead}) from $location", e)
    }
  }

  override def readToByteChannel(dest: WritableByteChannel, offset: Long, nbytes: Long): Long = {
    if (nbytes <= 0) return 0L
    val fileLen = totalLength
    if (offset >= fileLen) return 0L

    val remainingTotal = math.min(nbytes, fileLen - offset)
    var pos = offset
    var totalWritten = 0L
    val chunkSize = math.max(bufferSize, 64 * 1024)

    while (totalWritten < remainingTotal) {
      val toRead = math.min(chunkSize.toLong, remainingTotal - totalWritten).toInt
      val bytes = rangeReader.readRange(pos, toRead)
      if (bytes.isEmpty) return totalWritten
      val bb = ByteBuffer.wrap(bytes)
      while (bb.hasRemaining) {
        dest.write(bb)
      }
      pos += bytes.length
      totalWritten += bytes.length
    }
    totalWritten
  }
}

object RangeReaderRandomAccessFile {
  val DefaultBufferSize: Int = 64 * 1024

  def open(path: String, bufferSize: Int = DefaultBufferSize): RangeReaderRandomAccessFile = {
    val normalized = RangeReaderUtils.normalizePath(path)
    new RangeReaderRandomAccessFile(RangeReaderUtils.openRangeReader(normalized), normalized, bufferSize)
  }
}
