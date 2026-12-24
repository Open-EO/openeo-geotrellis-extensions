package org.openeo.geotrellis.layers.raster_source

import com.github.benmanes.caffeine.cache.{Cache, Caffeine, RemovalCause}
import geotrellis.util.RangeReader
import org.slf4j.LoggerFactory

import java.io.IOException
import java.net.URI
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.{Path, StandardOpenOption}
import java.util.concurrent.TimeUnit

/**
 * Executor-wide cached [[RangeReader]] implementations:
 *
 * - Local files use a pooled read-only [[FileChannel]] with positional `pread` reads (avoiding
 *   per-read file open/close overhead).
 * - Remote URIs (`s3://`, `http(s)://`) wrap the registered GeoTrellis [[RangeReader]] with a
 *   byte-weighted Caffeine block cache (default 64 MiB, 256 KiB blocks) and cached `totalLength`,
 *   eliminating repeated `HEAD` requests and header/index re-reads.
 */
object CachingRangeReader {
  private val logger = LoggerFactory.getLogger(getClass)

  private val DefaultBlockBytes: Int = 256 * 1024
  private val DefaultCacheMiB: Long =
    sys.env.get("RANGE_READER_CACHE_MB").flatMap(_.trim.toLongOption).filter(_ >= 0L).getOrElse(64L)

  private final case class BlockKey(uri: String, blockIndex: Long)

  private val blockCache: Cache[BlockKey, Array[Byte]] = Caffeine.newBuilder()
    .maximumWeight(DefaultCacheMiB * 1024L * 1024L)
    .weigher((_: BlockKey, bytes: Array[Byte]) => bytes.length)
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  private val lengthCache: Cache[String, java.lang.Long] = Caffeine.newBuilder()
    .maximumSize(4096)
    .expireAfterAccess(15, TimeUnit.MINUTES)
    .build()

  private val channelCache: Cache[Path, FileChannel] = Caffeine.newBuilder()
    .maximumSize(256)
    .expireAfterAccess(5, TimeUnit.MINUTES)
    .removalListener((_: Path, ch: FileChannel, _: RemovalCause) => {
      if (ch != null) {
        try ch.close() catch { case _: Exception => () }
      }
    })
    .build()

  private def getChannel(path: Path): FileChannel = {
    val existing = channelCache.getIfPresent(path)
    if (existing != null && existing.isOpen) existing
    else {
      val opened = FileChannel.open(path, StandardOpenOption.READ)
      val prev = channelCache.asMap().putIfAbsent(path, opened)
      if (prev != null && prev.isOpen) {
        try opened.close() catch { case _: Exception => () }
        prev
      } else {
        if (prev != null) channelCache.put(path, opened)
        opened
      }
    }
  }

  def forLocal(path: Path): RangeReader = new FileChannelRangeReader(path.toAbsolutePath.normalize())

  def forRemote(uri: String): RangeReader = {
    if (DefaultCacheMiB <= 0L) RangeReader(URI.create(uri))
    else new BlockCachingRangeReader(uri, DefaultBlockBytes)
  }

  private[raster_source] def invalidateAll(): Unit = {
    blockCache.invalidateAll()
    lengthCache.invalidateAll()
    channelCache.invalidateAll()
  }

  /** Lock-free positional-read [[RangeReader]] backed by a pooled [[FileChannel]]. */
  private class FileChannelRangeReader(path: Path) extends RangeReader {
    override lazy val totalLength: Long = getChannel(path).size()

    override protected def readClippedRange(start: Long, length: Int): Array[Byte] = {
      if (length <= 0) return Array.emptyByteArray
      val out = new Array[Byte](length)
      val buf = ByteBuffer.wrap(out)
      var pos = start
      var channel = getChannel(path)
      var retried = false
      while (buf.hasRemaining) {
        try {
          val n = channel.read(buf, pos)
          if (n < 0) {
            val readSoFar = buf.position()
            return if (readSoFar == length) out else java.util.Arrays.copyOf(out, readSoFar)
          }
          pos += n
        } catch {
          case _: java.nio.channels.ClosedChannelException if !retried =>
            retried = true
            channelCache.invalidate(path)
            channel = getChannel(path)
        }
      }
      out
    }
  }

  /** Byte-block caching wrapper around a remote (S3/HTTP) [[RangeReader]]. */
  private class BlockCachingRangeReader(uri: String, blockSize: Int) extends RangeReader {
    private lazy val underlying: RangeReader = RangeReader(URI.create(uri))

    override lazy val totalLength: Long = {
      val cached = lengthCache.getIfPresent(uri)
      if (cached != null) cached.longValue()
      else {
        val len = underlying.totalLength
        lengthCache.put(uri, java.lang.Long.valueOf(len))
        len
      }
    }

    override protected def readClippedRange(start: Long, length: Int): Array[Byte] = {
      if (length <= 0) return Array.emptyByteArray
      // Bypass block cache for very large single-shot range reads to avoid cache churn
      if (length > blockSize * 4) {
        val raw = underlying.readRange(start, length)
        return if (raw.length > length) java.util.Arrays.copyOf(raw, length) else raw
      }

      val out = new Array[Byte](length)
      var written = 0
      var pos = start
      while (written < length) {
        val blockIdx = pos / blockSize
        val blockOffset = (pos % blockSize).toInt
        val block = getOrFetchBlock(blockIdx)
        val avail = block.length - blockOffset
        if (avail <= 0) {
          return if (written == length) out else java.util.Arrays.copyOf(out, written)
        }
        val toCopy = math.min(length - written, avail)
        System.arraycopy(block, blockOffset, out, written, toCopy)
        written += toCopy
        pos += toCopy
      }
      out
    }

    private def getOrFetchBlock(blockIdx: Long): Array[Byte] = {
      val key = BlockKey(uri, blockIdx)
      val cached = blockCache.getIfPresent(key)
      if (cached != null) return cached

      val blockStart = blockIdx * blockSize.toLong
      val remaining = totalLength - blockStart
      if (remaining <= 0L) return Array.emptyByteArray
      val fetchLen = math.min(blockSize.toLong, remaining).toInt
      val raw = try {
        underlying.readRange(blockStart, fetchLen)
      } catch {
        case e: IOException => throw e
        case e: Exception => throw new IOException(s"Failed fetching block $blockIdx ($blockStart+$fetchLen) from $uri", e)
      }
      // Guard against HttpRangeReader returning length + 1 bytes
      val trimmed = if (raw.length > fetchLen) java.util.Arrays.copyOf(raw, fetchLen) else raw
      blockCache.put(key, trimmed)
      trimmed
    }
  }
}
