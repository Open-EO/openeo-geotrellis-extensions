package org.openeo.geotrellis.zarr

import dev.zarr.zarrjava.store.{FilesystemStore, StoreException}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, Paths, StandardCopyOption, StandardOpenOption}
import java.util.UUID

/**
 * Speculation-safe [[FilesystemStore]] that writes each object to a unique sibling temporary file and atomically
 * renames it into place.
 *
 * The upstream [[FilesystemStore.set]] opens targets directly with `CREATE | TRUNCATE_EXISTING | WRITE`, which can
 * corrupt or truncate compressed chunks if two Spark speculative task attempts write the same chunk concurrently on
 * POSIX or FUSE (`s3fs`) mounts.
 */
private[zarr] class AtomicFilesystemStore(root: Path) extends FilesystemStore(root) {
  def this(root: String) = this(Paths.get(root))

  override def set(keys: Array[String], bytes: ByteBuffer): Unit = {
    val target = resolve(keys: _*).toPath.toAbsolutePath
    val parent = target.getParent
    try {
      if (parent != null) Files.createDirectories(parent)
    } catch {
      case e: IOException =>
        throw StoreException.writeFailed(toString, keys, e)
    }

    val tmp = parent.resolve(s".${target.getFileName}.${UUID.randomUUID()}.tmp")
    var moved = false
    try {
      val slice = bytes.duplicate()
      val channel = Files.newByteChannel(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      try {
        while (slice.hasRemaining) {
          channel.write(slice)
        }
      } finally {
        channel.close()
      }
      try {
        Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
      } catch {
        case _: AtomicMoveNotSupportedException =>
          Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING)
      }
      moved = true
    } catch {
      case e: IOException =>
        throw StoreException.writeFailed(toString, keys, e)
    } finally {
      if (!moved) {
        try Files.deleteIfExists(tmp)
        catch { case _: Throwable => () }
      }
    }
  }
}
