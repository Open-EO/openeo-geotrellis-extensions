package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine, RemovalCause}
import com.sun.jna.Pointer
import com.sun.jna.ptr.PointerByReference
import geotrellis.raster._
import geotrellis.util.RangeReader
import org.slf4j.LoggerFactory

import java.io.IOException
import java.util.concurrent.TimeUnit

/**
 * Windowed, reduced-resolution JPEG2000 decoder backed by libopenjp2 via JNA [[OpenJpegNative]].
 *
 * For tiled JP2 images (such as Sentinel-2 1024x1024 / 640x640 / 2048x2048 tiles), maintains:
 *  - a bounded executor-wide cache of open `(codec, stream, image)` handles using `opj_get_decoded_tile`,
 *    avoiding repeated header/SOT marker scans across tiles; and
 *  - a byte-weighted Caffeine cache of decoded JP2 tiles (`JP2_TILE_CACHE_MB` / `GDAL_CACHEMAX`),
 *    so adjacent 256x256 Spark tile reads inside the same 1024x1024 JP2 tile decode it once.
 */
object OpenJpegDecoder {
  private val logger = LoggerFactory.getLogger(getClass)

  // Small OpenJPEG internal stream buffer minimizes over-reading when skipping SOT markers;
  // remote I/O coalescing is handled by CachingRangeReader underneath.
  private val StreamBufferBytes: Long = 16L * 1024L

  private val TileCacheMiB: Long =
    sys.env.get("JP2_TILE_CACHE_MB")
      .orElse(sys.env.get("GDAL_CACHEMAX"))
      .flatMap(_.trim.toLongOption)
      .filter(_ >= 0L)
      .getOrElse(150L)

  private val CodecCacheSize: Long =
    sys.env.get("JP2_CODEC_CACHE_SIZE")
      .orElse(sys.env.get("GDAL_DATASET_CACHE_SIZE"))
      .flatMap(_.trim.toLongOption)
      .filter(_ > 0L)
      .getOrElse(16L)

  private final case class TileCacheKey(location: String, reduceFactor: Int, tileIndex: Int)
  private final case class CodecCacheKey(location: String, reduceFactor: Int)

  private val tileCache: Cache[TileCacheKey, MultibandTile] = Caffeine.newBuilder()
    .maximumWeight(TileCacheMiB * 1024L * 1024L)
    .weigher((_: TileCacheKey, tile: MultibandTile) =>
      math.max(1, tile.bandCount * tile.cols * tile.rows * tile.cellType.bytes)
    )
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  private val codecCache: Cache[CodecCacheKey, CachedCodecHandle] = Caffeine.newBuilder()
    .maximumSize(CodecCacheSize)
    .expireAfterAccess(5, TimeUnit.MINUTES)
    .removalListener((_: CodecCacheKey, handle: CachedCodecHandle, _: RemovalCause) => {
      if (handle != null) handle.close()
    })
    .build()

  def isAvailable: Boolean = OpenJpegNative.Loader.isAvailable

  def version: String = OpenJpegNative.Loader.get().opj_version()

  private def defaultNumThreads: Int =
    sys.env.get("OPENJPEG_NUM_THREADS")
      .flatMap(_.trim.toIntOption)
      .filter(_ > 0)
      .getOrElse(math.min(4, math.max(1, Runtime.getRuntime.availableProcessors())))

  private[raster_source] def invalidateCaches(): Unit = {
    tileCache.invalidateAll()
    codecCache.invalidateAll()
  }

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
    if (metadata.isTiledForCaching) {
      decodeTiledWindow(rangeReader, location, metadata, bounds, bands, reduceFactor)
    } else {
      decodeAreaDirect(rangeReader, location, metadata, bounds, bands, reduceFactor)
    }
  }

  private def decodeTiledWindow(
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    bounds: GridBounds[Long],
    bands: Seq[Int],
    reduceFactor: Int
  ): MultibandTile = {
    val factor = 1L << reduceFactor
    val fullX0 = bounds.colMin * factor
    val fullY0 = bounds.rowMin * factor
    val fullX1 = math.min(metadata.width.toLong - 1L, (bounds.colMax + 1L) * factor - 1L)
    val fullY1 = math.min(metadata.height.toLong - 1L, (bounds.rowMax + 1L) * factor - 1L)

    val txMin = math.max(0, (fullX0 / metadata.tileWidth).toInt)
    val txMax = math.min(metadata.numTilesX - 1, (fullX1 / metadata.tileWidth).toInt)
    val tyMin = math.max(0, (fullY0 / metadata.tileHeight).toInt)
    val tyMax = math.min(metadata.numTilesY - 1, (fullY1 / metadata.tileHeight).toInt)

    // Fast path: requested window fits inside a single JP2 tile
    if (txMin == txMax && tyMin == tyMax) {
      val tileIdx = tyMin * metadata.numTilesX + txMin
      val jp2Tile = getOrDecodeTile(rangeReader, location, metadata, reduceFactor, tileIdx)
      val tileBounds = metadata.tileBoundsAtReduce(txMin, tyMin, reduceFactor)
      val localColMin = (bounds.colMin - tileBounds.colMin).toInt
      val localRowMin = (bounds.rowMin - tileBounds.rowMin).toInt
      val localColMax = (bounds.colMax - tileBounds.colMin).toInt
      val localRowMax = (bounds.rowMax - tileBounds.rowMin).toInt
      val selected = bands.map { b =>
        val bandTile = jp2Tile.band(b)
        if (localColMin == 0 && localRowMin == 0 && localColMax == bandTile.cols - 1 && localRowMax == bandTile.rows - 1) {
          bandTile
        } else {
          bandTile.crop(localColMin, localRowMin, localColMax, localRowMax)
        }
      }
      return MultibandTile(selected)
    }

    // Multi-tile stitch path
    val outCols = bounds.width.toInt
    val outRows = bounds.height.toInt
    val nativeCellType = metadata.cellType
    val outBands = Array.fill(bands.size)(ArrayTile.empty(nativeCellType, outCols, outRows))

    var ty = tyMin
    while (ty <= tyMax) {
      var tx = txMin
      while (tx <= txMax) {
        val tileBounds = metadata.tileBoundsAtReduce(tx, ty, reduceFactor)
        bounds.intersection(tileBounds).foreach { overlap =>
          val tileIdx = ty * metadata.numTilesX + tx
          val jp2Tile = getOrDecodeTile(rangeReader, location, metadata, reduceFactor, tileIdx)
          val srcCol0 = (overlap.colMin - tileBounds.colMin).toInt
          val srcRow0 = (overlap.rowMin - tileBounds.rowMin).toInt
          val dstCol0 = (overlap.colMin - bounds.colMin).toInt
          val dstRow0 = (overlap.rowMin - bounds.rowMin).toInt
          val copyW = overlap.width.toInt
          val copyH = overlap.height.toInt

          var bi = 0
          while (bi < bands.size) {
            copyTileRegion(jp2Tile.band(bands(bi)), srcCol0, srcRow0, outBands(bi), dstCol0, dstRow0, copyW, copyH)
            bi += 1
          }
        }
        tx += 1
      }
      ty += 1
    }

    MultibandTile(outBands.toSeq)
  }

  private def copyTileRegion(
    src: Tile,
    srcCol0: Int,
    srcRow0: Int,
    dst: MutableArrayTile,
    dstCol0: Int,
    dstRow0: Int,
    width: Int,
    height: Int
  ): Unit = {
    (src, dst) match {
      case (s: UShortArrayTile, d: UShortArrayTile) =>
        var r = 0
        while (r < height) {
          System.arraycopy(s.array, (srcRow0 + r) * s.cols + srcCol0, d.array, (dstRow0 + r) * d.cols + dstCol0, width)
          r += 1
        }
      case (s: ShortArrayTile, d: ShortArrayTile) =>
        var r = 0
        while (r < height) {
          System.arraycopy(s.array, (srcRow0 + r) * s.cols + srcCol0, d.array, (dstRow0 + r) * d.cols + dstCol0, width)
          r += 1
        }
      case (s: UByteArrayTile, d: UByteArrayTile) =>
        var r = 0
        while (r < height) {
          System.arraycopy(s.array, (srcRow0 + r) * s.cols + srcCol0, d.array, (dstRow0 + r) * d.cols + dstCol0, width)
          r += 1
        }
      case (s: ByteArrayTile, d: ByteArrayTile) =>
        var r = 0
        while (r < height) {
          System.arraycopy(s.array, (srcRow0 + r) * s.cols + srcCol0, d.array, (dstRow0 + r) * d.cols + dstCol0, width)
          r += 1
        }
      case (s: IntArrayTile, d: IntArrayTile) =>
        var r = 0
        while (r < height) {
          System.arraycopy(s.array, (srcRow0 + r) * s.cols + srcCol0, d.array, (dstRow0 + r) * d.cols + dstCol0, width)
          r += 1
        }
      case _ =>
        var r = 0
        while (r < height) {
          var c = 0
          while (c < width) {
            dst.set(dstCol0 + c, dstRow0 + r, src.get(srcCol0 + c, srcRow0 + r))
            c += 1
          }
          r += 1
        }
    }
  }

  private def getOrDecodeTile(
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    reduceFactor: Int,
    tileIndex: Int
  ): MultibandTile = {
    val cacheKey = TileCacheKey(location, reduceFactor, tileIndex)
    if (TileCacheMiB > 0L) {
      val cached = tileCache.getIfPresent(cacheKey)
      if (cached != null) return cached
    }

    val decoded = decodeTileWithCachedCodec(rangeReader, location, metadata, reduceFactor, tileIndex)
    if (TileCacheMiB > 0L) {
      tileCache.put(cacheKey, decoded)
    }
    decoded
  }

  private def decodeTileWithCachedCodec(
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    reduceFactor: Int,
    tileIndex: Int
  ): MultibandTile = {
    val key = CodecCacheKey(location, reduceFactor)
    var attempt = 0
    while (attempt < 2) {
      val handle = getOrOpenCodecHandle(key, rangeReader, location, metadata, reduceFactor)
      try {
        handle.decodeTile(tileIndex, metadata.cellType) match {
          case Some(tile) => return tile
          case None =>
            // Handle was closed due to concurrent cache eviction; retry with a fresh handle.
            codecCache.invalidate(key)
            attempt += 1
        }
      } catch {
        case e: IOException =>
          codecCache.invalidate(key)
          throw e
      }
    }
    throw new IOException(s"Failed to decode JP2 tile $tileIndex from $location after retry")
  }

  private def getOrOpenCodecHandle(
    key: CodecCacheKey,
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    reduceFactor: Int
  ): CachedCodecHandle = {
    val existing = codecCache.getIfPresent(key)
    if (existing != null && !existing.isClosed) existing
    else {
      val opened = CachedCodecHandle.open(rangeReader, location, metadata.isRawCodestream, reduceFactor)
      val prev = codecCache.asMap().putIfAbsent(key, opened)
      if (prev != null && !prev.isClosed) {
        opened.close()
        prev
      } else {
        if (prev != null) codecCache.put(key, opened)
        opened
      }
    }
  }

  /**
   * Reusable open OpenJPEG codec + stream + header handle for `opj_get_decoded_tile`.
   * Synchronized per handle so tile decodes and eviction-driven cleanup never race.
   */
  private final class CachedCodecHandle private (
    location: String,
    lib: OpenJpegNative,
    codec: Pointer,
    stream: Pointer,
    imagePtr: Pointer,
    errors: StringBuilder,
    streamState: StreamState
  ) {
    @volatile private var closed: Boolean = false

    def isClosed: Boolean = closed

    def decodeTile(tileIndex: Int, nativeCellType: CellType): Option[MultibandTile] = synchronized {
      if (closed) return None
      errors.clear()
      streamState.lastException = null

      if (lib.opj_get_decoded_tile(codec, stream, imagePtr, tileIndex) != OpenJpegNative.OPJ_TRUE) {
        val detail = if (errors.nonEmpty) s" (${errors.toString.stripSuffix("; ")})" else ""
        if (streamState.lastException != null) {
          throw new IOException(s"OpenJPEG failed decoding tile $tileIndex of $location$detail", streamState.lastException)
        }
        throw new IOException(s"OpenJPEG failed decoding tile $tileIndex of $location$detail")
      }

      val image = new OpenJpegNative.OpjImage(imagePtr)
      val components = image.getComponents
      val tiles = components.indices.map { bandIdx =>
        val comp = components(bandIdx)
        if (comp.data == null) {
          throw new IOException(s"OpenJPEG decoded null component buffer for band $bandIdx tile $tileIndex of $location")
        }
        val rawInts = comp.data.getIntArray(0L, comp.w * comp.h)
        intsToTile(rawInts, comp.w, comp.h, nativeCellType)
      }
      Some(MultibandTile(tiles))
    }

    def close(): Unit = synchronized {
      if (!closed) {
        closed = true
        if (imagePtr != null) lib.opj_image_destroy(imagePtr)
        if (stream != null) lib.opj_stream_destroy(stream)
        if (codec != null) lib.opj_destroy_codec(codec)
      }
    }
  }

  /** Strongly retains JNA callbacks alongside stream position for the lifetime of an OpenJPEG stream. */
  private final class StreamState(
    rangeReader: RangeReader,
    location: String,
    errors: StringBuilder
  ) {
    val totalLength: Long = rangeReader.totalLength
    var position: Long = 0L
    var lastException: Throwable = _

    val readFn: OpenJpegNative.OpjStreamReadFn = new OpenJpegNative.OpjStreamReadFn {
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
            lastException = t
            new OpenJpegNative.SizeT(-1L)
        }
      }
    }

    val skipFn: OpenJpegNative.OpjStreamSkipFn = new OpenJpegNative.OpjStreamSkipFn {
      override def invoke(nbBytes: Long, userData: Pointer): Long = {
        val next = position + nbBytes
        if (next < 0L || next > totalLength) -1L
        else {
          position = next
          nbBytes
        }
      }
    }

    val seekFn: OpenJpegNative.OpjStreamSeekFn = new OpenJpegNative.OpjStreamSeekFn {
      override def invoke(nbBytes: Long, userData: Pointer): Int = {
        if (nbBytes < 0L || nbBytes > totalLength) OpenJpegNative.OPJ_FALSE
        else {
          position = nbBytes
          OpenJpegNative.OPJ_TRUE
        }
      }
    }

    val errorHandler: OpenJpegNative.OpjMsgCallback = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = {
        if (msg != null) errors.append(msg.trim).append("; ")
      }
    }

    val warningHandler: OpenJpegNative.OpjMsgCallback = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = {
        if (msg != null && logger.isDebugEnabled) logger.debug(s"OpenJPEG warning ($location): ${msg.trim}")
      }
    }

    val infoHandler: OpenJpegNative.OpjMsgCallback = new OpenJpegNative.OpjMsgCallback {
      override def invoke(msg: String, clientData: Pointer): Unit = ()
    }
  }

  private object CachedCodecHandle {
    def open(
      rangeReader: RangeReader,
      location: String,
      isRawCodestream: Boolean,
      reduceFactor: Int
    ): CachedCodecHandle = {
      val lib = OpenJpegNative.Loader.get()
      val errors = new StringBuilder
      val state = new StreamState(rangeReader, location, errors)
      val codecFormat = if (isRawCodestream) OpenJpegNative.OPJ_CODEC_J2K else OpenJpegNative.OPJ_CODEC_JP2

      var codec: Pointer = null
      var stream: Pointer = null
      var imagePtr: Pointer = null

      def fail(step: String): Nothing = {
        if (imagePtr != null) lib.opj_image_destroy(imagePtr)
        if (stream != null) lib.opj_stream_destroy(stream)
        if (codec != null) lib.opj_destroy_codec(codec)
        val detail = if (errors.nonEmpty) s" (${errors.toString.stripSuffix("; ")})" else ""
        if (state.lastException != null) {
          throw new IOException(s"OpenJPEG failed during $step for $location$detail", state.lastException)
        }
        throw new IOException(s"OpenJPEG failed during $step for $location$detail")
      }

      codec = lib.opj_create_decompress(codecFormat)
      if (codec == null) fail("opj_create_decompress")

      lib.opj_set_error_handler(codec, state.errorHandler, null)
      lib.opj_set_warning_handler(codec, state.warningHandler, null)
      lib.opj_set_info_handler(codec, state.infoHandler, null)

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
      lib.opj_stream_set_user_data_length(stream, state.totalLength)
      lib.opj_stream_set_read_function(stream, state.readFn)
      lib.opj_stream_set_skip_function(stream, state.skipFn)
      lib.opj_stream_set_seek_function(stream, state.seekFn)

      val imageRef = new PointerByReference()
      if (lib.opj_read_header(stream, codec, imageRef) != OpenJpegNative.OPJ_TRUE) fail("opj_read_header")
      imagePtr = imageRef.getValue
      if (imagePtr == null) fail("opj_read_header returned null image")

      if (reduceFactor > 0) {
        lib.opj_set_decoded_resolution_factor(codec, reduceFactor)
      }

      new CachedCodecHandle(location, lib, codec, stream, imagePtr, errors, state)
    }
  }

  /** Direct windowed decode fallback for single-tile or non-standard JP2 images. */
  private def decodeAreaDirect(
    rangeReader: RangeReader,
    location: String,
    metadata: Jp2MetadataParser.Jp2Metadata,
    bounds: GridBounds[Long],
    bands: Seq[Int],
    reduceFactor: Int
  ): MultibandTile = {
    val lib = OpenJpegNative.Loader.get()
    val errors = new StringBuilder
    val state = new StreamState(rangeReader, location, errors)
    val codecFormat = if (metadata.isRawCodestream) OpenJpegNative.OPJ_CODEC_J2K else OpenJpegNative.OPJ_CODEC_JP2

    var codec: Pointer = null
    var stream: Pointer = null
    var imagePtr: Pointer = null

    def fail(step: String): Nothing = {
      val detail = if (errors.nonEmpty) s" (${errors.toString.stripSuffix("; ")})" else ""
      if (state.lastException != null) {
        throw new IOException(s"OpenJPEG failed during $step for $location$detail", state.lastException)
      }
      throw new IOException(s"OpenJPEG failed during $step for $location$detail")
    }

    try {
      codec = lib.opj_create_decompress(codecFormat)
      if (codec == null) fail("opj_create_decompress")

      lib.opj_set_error_handler(codec, state.errorHandler, null)
      lib.opj_set_warning_handler(codec, state.warningHandler, null)
      lib.opj_set_info_handler(codec, state.infoHandler, null)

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
      lib.opj_stream_set_user_data_length(stream, state.totalLength)
      lib.opj_stream_set_read_function(stream, state.readFn)
      lib.opj_stream_set_skip_function(stream, state.skipFn)
      lib.opj_stream_set_seek_function(stream, state.seekFn)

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
      if (lib.opj_end_decompress(codec, stream) != OpenJpegNative.OPJ_TRUE && state.lastException != null) {
        fail("opj_end_decompress")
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
      if (state == null) ()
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
