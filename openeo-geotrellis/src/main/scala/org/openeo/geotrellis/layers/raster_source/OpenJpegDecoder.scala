package org.openeo.geotrellis.layers.raster_source

import com.sun.jna.Pointer
import com.sun.jna.ptr.PointerByReference
import geotrellis.raster._
import geotrellis.util.RangeReader
import org.slf4j.LoggerFactory

import java.io.IOException

/**
 * Windowed, reduced-resolution JPEG2000 decoder backed by libopenjp2 via JNA [[OpenJpegNative]].
 *
 * Streams directly from a GeoTrellis [[RangeReader]] so only header and intersecting tile/precinct
 * byte ranges are fetched from local disk, S3, or HTTP/HTTPS.
 */
object OpenJpegDecoder {
  private val logger = LoggerFactory.getLogger(getClass)
  private val StreamBufferBytes: Long = 256L * 1024L

  def isAvailable: Boolean = OpenJpegNative.Loader.isAvailable

  def version: String = OpenJpegNative.Loader.get().opj_version()

  private def defaultNumThreads: Int =
    sys.env.get("OPENJPEG_NUM_THREADS").flatMap(_.trim.toIntOption).filter(_ > 0).getOrElse(1)

  /**
   * Decodes the requested `bands` for the overview pixel window `bounds` at reduction level `reduceFactor`.
   *
   * `bounds` must already be clamped to the overview grid `[0, ovrCols - 1] x [0, ovrRows - 1]`.
   */
  def decodeWindow(
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    bounds: GridBounds[Long],
    bands: Seq[Int],
    reduceFactor: Int
  ): MultibandTile = {
    val lib = OpenJpegNative.Loader.get()
    val totalLength = rangeReader.totalLength
    var position = 0L
    val errors = new StringBuilder
    var streamException: Throwable = null

    // Keep all JNA callbacks strongly referenced until codec & stream are destroyed.
    val readFn = new OpenJpegNative.OpjStreamReadFn {
      override def invoke(buffer: Pointer, nbBytes: OpenJpegNative.SizeT, userData: Pointer): OpenJpegNative.SizeT = {
        try {
          if (position >= totalLength) return new OpenJpegNative.SizeT(-1L)
          val requested = nbBytes.longValue()
          if (requested <= 0L) return new OpenJpegNative.SizeT(0L)
          val toRead = math.min(requested, totalLength - position).toInt
          val bytes = rangeReader.readRange(position, toRead)
          if (bytes.isEmpty) return new OpenJpegNative.SizeT(-1L)
          val count = math.min(bytes.length, toRead)
          buffer.write(0L, bytes, 0, count)
          position += count
          new OpenJpegNative.SizeT(count.toLong)
        } catch {
          case t: Throwable =>
            streamException = t
            new OpenJpegNative.SizeT(-1L)
        }
      }
    }

    val skipFn = new OpenJpegNative.OpjStreamSkipFn {
      override def invoke(nbBytes: Long, userData: Pointer): Long = {
        val next = position + nbBytes
        if (next < 0L || next > totalLength) -1L
        else {
          position = next
          nbBytes
        }
      }
    }

    val seekFn = new OpenJpegNative.OpjStreamSeekFn {
      override def invoke(nbBytes: Long, userData: Pointer): Int = {
        if (nbBytes < 0L || nbBytes > totalLength) OpenJpegNative.OPJ_FALSE
        else {
          position = nbBytes
          OpenJpegNative.OPJ_TRUE
        }
      }
    }

    val errorHandler = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = {
        if (msg != null) errors.append(msg.trim).append("; ")
      }
    }

    val warningHandler = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = {
        if (msg != null && logger.isDebugEnabled) logger.debug(s"OpenJPEG warning ($location): ${msg.trim}")
      }
    }

    val infoHandler = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = ()
    }

    val codecFormat = if (metadata.isRawCodestream) OpenJpegNative.OPJ_CODEC_J2K else OpenJpegNative.OPJ_CODEC_JP2
    var codec: Pointer = null
    var stream: Pointer = null
    var imagePtr: Pointer = null

    def fail(step: String): Nothing = {
      val detail = if (errors.nonEmpty) s" (${errors.toString.stripSuffix("; ")})" else ""
      if (streamException != null) {
        throw new IOException(s"OpenJPEG failed during $step for $location$detail", streamException)
      }
      throw new IOException(s"OpenJPEG failed during $step for $location$detail")
    }

    try {
      codec = lib.opj_create_decompress(codecFormat)
      if (codec == null) fail("opj_create_decompress")

      lib.opj_set_error_handler(codec, errorHandler, null)
      lib.opj_set_warning_handler(codec, warningHandler, null)
      lib.opj_set_info_handler(codec, infoHandler, null)

      val params = new OpenJpegNative.OpjDParameters()
      lib.opj_set_default_decoder_parameters(params)
      params.cp_reduce = reduceFactor
      if (lib.opj_setup_decoder(codec, params) != OpenJpegNative.OPJ_TRUE) fail("opj_setup_decoder")

      val threads = defaultNumThreads
      if (threads > 1) {
        lib.opj_codec_set_threads(codec, threads)
      }

      stream = lib.opj_stream_create(new OpenJpegNative.SizeT(StreamBufferBytes), OpenJpegNative.OPJ_TRUE)
      if (stream == null) fail("opj_stream_create")
      lib.opj_stream_set_user_data(stream, null, null)
      lib.opj_stream_set_user_data_length(stream, totalLength)
      lib.opj_stream_set_read_function(stream, readFn)
      lib.opj_stream_set_skip_function(stream, skipFn)
      lib.opj_stream_set_seek_function(stream, seekFn)

      val imageRef = new PointerByReference()
      if (lib.opj_read_header(stream, codec, imageRef) != OpenJpegNative.OPJ_TRUE) fail("opj_read_header")
      imagePtr = imageRef.getValue
      if (imagePtr == null) fail("opj_read_header returned null image")

      val factor = 1 << reduceFactor
      val daX0 = (bounds.colMin * factor).toInt
      val daY0 = (bounds.rowMin * factor).toInt
      val daX1 = math.min(metadata.width, ((bounds.colMax + 1L) * factor).toInt)
      val daY1 = math.min(metadata.height, ((bounds.rowMax + 1L) * factor).toInt)

      if (lib.opj_set_decode_area(codec, imagePtr, daX0, daY0, daX1, daY1) != OpenJpegNative.OPJ_TRUE) {
        fail(s"opj_set_decode_area($daX0, $daY0, $daX1, $daY1)")
      }

      if (lib.opj_decode(codec, stream, imagePtr) != OpenJpegNative.OPJ_TRUE) fail("opj_decode")
      if (lib.opj_end_decompress(codec, stream) != OpenJpegNative.OPJ_TRUE) {
        // Non-fatal in some partial streams if image data is already decoded, but check streamException
        if (streamException != null) fail("opj_end_decompress")
      }

      val image = new OpenJpegNative.OpjImage(imagePtr)
      val components = image.getComponents
      val expectedCols = bounds.width.toInt
      val expectedRows = bounds.height.toInt
      val nativeCellType = metadata.cellType

      val tiles = bands.map { bandIdx =>
        if (bandIdx < 0 || bandIdx >= components.length) {
          throw new IllegalArgumentException(s"Invalid JP2 band index $bandIdx for $location (${components.length} components)")
        }
        val comp = components(bandIdx)
        if (comp.data == null) {
          throw new IOException(s"OpenJPEG decoded null component buffer for band $bandIdx of $location")
        }
        val decodedW = comp.w
        val decodedH = comp.h
        val rawInts = comp.data.getIntArray(0L, decodedW * decodedH)
        val tile = intsToTile(rawInts, decodedW, decodedH, nativeCellType)
        if (decodedW == expectedCols && decodedH == expectedRows) tile
        else tile.crop(0, 0, math.min(expectedCols, decodedW) - 1, math.min(expectedRows, decodedH) - 1)
      }

      MultibandTile(tiles)
    } finally {
      if (imagePtr != null) lib.opj_image_destroy(imagePtr)
      if (stream != null) lib.opj_stream_destroy(stream)
      if (codec != null) lib.opj_destroy_codec(codec)
      // Prevent JIT from collecting callbacks early
      if (readFn == null || skipFn == null || seekFn == null || errorHandler == null || warningHandler == null || infoHandler == null) {
        ()
      }
    }
  }

  private def intsToTile(samples: Array[Int], cols: Int, rows: Int, cellType: CellType): Tile = {
    val n = cols * rows
    cellType match {
      case UByteCellType =>
        val out = new Array[Byte](n)
        var i = 0
        while (i < n) { out(i) = samples(i).toByte; i += 1 }
        UByteArrayTile(out, cols, rows, UByteCellType)
      case ByteCellType =>
        val out = new Array[Byte](n)
        var i = 0
        while (i < n) { out(i) = samples(i).toByte; i += 1 }
        ByteArrayTile(out, cols, rows, ByteCellType)
      case UShortCellType =>
        val out = new Array[Short](n)
        var i = 0
        while (i < n) { out(i) = samples(i).toShort; i += 1 }
        UShortArrayTile(out, cols, rows, UShortCellType)
      case ShortCellType =>
        val out = new Array[Short](n)
        var i = 0
        while (i < n) { out(i) = samples(i).toShort; i += 1 }
        ShortArrayTile(out, cols, rows, ShortCellType)
      case _ =>
        IntArrayTile(samples, cols, rows, IntCellType)
    }
  }
}
