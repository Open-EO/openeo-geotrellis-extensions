package org.openeo.geotrellis.onnx

import ai.onnxruntime.{OrtEnvironment, OrtSession}
import org.apache.commons.io.FileUtils
import org.openeo.logging.JsonLayout
import org.slf4j.LoggerFactory

import java.net.URL
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{ScheduledFuture, ScheduledThreadPoolExecutor, ThreadFactory, TimeUnit}
import scala.collection.mutable
import scala.util.control.NonFatal

/**
 * JVM-wide (i.e. per Spark executor) cache of ONNX sessions, keyed by model location.
 *
 * Sessions are reference counted: every [[acquire]] must be matched by a [[release]] (preferably through
 * [[withSession]]). When the last user releases a session, it is closed after `idleTimeoutMillis`,
 * unless it is acquired again in the meantime. Sessions in use are never closed.
 */
object OnnxSessionCache {

  private val logger = LoggerFactory.getLogger(getClass)

  @volatile var idleTimeoutMillis: Long = 30000L

  private final class Entry(val key: String,
                            val session: OrtSession,
                            val options: OrtSession.SessionOptions,
                            val modelFile: Path,
                            val isTemp: Boolean) {
    var refCount: Int = 0
    var pendingClose: Option[ScheduledFuture[_]] = None

    def close(): Unit = {
      try session.close() catch { case NonFatal(e) => logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: failed to close session for $key", e) }
      try options.close() catch { case NonFatal(e) => logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: failed to close session options for $key", e) }
      if (isTemp) deleteTempFile(modelFile)
    }
  }

  final class Handle private[OnnxSessionCache](private[OnnxSessionCache] val entry: Entry) {
    // Guarded by `lock`.
    private[OnnxSessionCache] var released: Boolean = false

    def session: OrtSession = entry.session
  }

  private val lock = new Object
  private val entries = mutable.Map[String, Entry]()

  private lazy val scheduler: ScheduledThreadPoolExecutor = {
    val executor = new ScheduledThreadPoolExecutor(1, new ThreadFactory {
      override def newThread(r: Runnable): Thread = {
        val t = new Thread(r, "onnx-session-cache-cleanup")
        t.setDaemon(true)
        t
      }
    })
    // Sessions are re-acquired very frequently (e.g. per tile), so drop cancelled close tasks from the queue right away.
    executor.setRemoveOnCancelPolicy(true)
    executor
  }

  def withSession[T](modelLocation: String)(f: OrtSession => T): T = {
    val handle = acquire(modelLocation)
    try f(handle.session) finally release(handle)
  }

  /**
   * Model loading happens under a global lock, so concurrent tasks needing the same model load it only once.
   */
  def acquire(modelLocation: String): Handle = lock.synchronized {
    val entry = entries.get(modelLocation) match {
      case Some(cached) =>
        if (cached.pendingClose.isDefined) logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: reusing idle session for $modelLocation, cancelling scheduled close")
        cached
      case None =>
        val created = createEntry(modelLocation)
        entries.put(modelLocation, created)
        created
    }
    entry.pendingClose.foreach(_.cancel(false))
    entry.pendingClose = None
    entry.refCount += 1
    if (logger.isDebugEnabled) logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: acquired session for $modelLocation, refCount=${entry.refCount}, cachedSessions=${entries.size}")
    new Handle(entry)
  }

  def release(handle: Handle): Unit = lock.synchronized {
    val entry = handle.entry
    if (handle.released) {
      logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: handle for session ${entry.key} released twice, refCount=${entry.refCount}")
      throw new IllegalStateException(s"ONNX: handle for session ${entry.key} was already released.")
    }
    handle.released = true
    if (entry.refCount <= 0) {
      logger.error(JsonLayout.DEVELOPER, s"predict_onnx: session for ${entry.key} has refCount=${entry.refCount} on release, this indicates a bug in the session cache")
      throw new IllegalStateException(s"ONNX: session for ${entry.key} released more often than acquired.")
    }
    entry.refCount -= 1
    if (logger.isDebugEnabled) logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: released session for ${entry.key}, refCount=${entry.refCount}")
    if (entry.refCount == 0) {
      val timeout = idleTimeoutMillis
      if (logger.isDebugEnabled) logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: session for ${entry.key} is idle, closing in ${timeout}ms unless reused")
      if (timeout <= 0) evictIfIdle(entry)
      else entry.pendingClose = Some(scheduler.schedule(new Runnable {
        override def run(): Unit = evictIfIdle(entry)
      }, timeout, TimeUnit.MILLISECONDS))
    }
  }

  /** Immediately closes all sessions that are not in use. */
  def closeIdleSessions(): Unit = lock.synchronized {
    entries.values.toList.foreach(evictIfIdle)
  }

  def size: Int = lock.synchronized(entries.size)

  private def evictIfIdle(entry: Entry): Unit = lock.synchronized {
    // Re-check: the entry may have been re-acquired (or already evicted) while this task was waiting for the lock.
    if (entry.refCount == 0 && entries.get(entry.key).exists(_ eq entry)) {
      entries.remove(entry.key)
      entry.pendingClose.foreach(_.cancel(false))
      entry.pendingClose = None
      logger.info(JsonLayout.DEVELOPER, s"predict_onnx: closing idle session for ${entry.key}, remaining cached sessions=${entries.size}")
      entry.close()
    } else if (logger.isDebugEnabled) {
      logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: not closing session for ${entry.key}: refCount=${entry.refCount}, stillCached=${entries.get(entry.key).exists(_ eq entry)}")
    }
  }

  private def deleteTempFile(file: Path): Unit =
    try Files.deleteIfExists(file)
    catch { case NonFatal(e) => logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: failed to delete temporary model file $file", e) }

  private def createEntry(modelLocation: String): Entry = {
    val modelPath = Paths.get(modelLocation)
    val (modelFile, isTemp) = if (Files.exists(modelPath)) {
      (modelPath, false)
    } else {
      val tempFile = Files.createTempFile(null, ".onnx")
      logger.info(JsonLayout.DEVELOPER, s"predict_onnx: downloading model $modelLocation to $tempFile")
      val start = System.nanoTime()
      try FileUtils.copyURLToFile(new URL(modelLocation), tempFile.toFile)
      catch {
        case e: Throwable =>
          logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: failed to download model $modelLocation after ${elapsedMillis(start)}ms", e)
          deleteTempFile(tempFile)
          throw e
      }
      logger.info(JsonLayout.DEVELOPER, s"predict_onnx: downloaded model $modelLocation (${Files.size(tempFile)} bytes) in ${elapsedMillis(start)}ms")
      tempFile.toFile.deleteOnExit()
      (tempFile, true)
    }
    val options = new OrtSession.SessionOptions()
    try {
      logger.info(JsonLayout.DEVELOPER, s"predict_onnx: creating session for $modelLocation")
      val start = System.nanoTime()
      val session = OrtEnvironment.getEnvironment().createSession(modelFile.toString, options)
      logger.info(JsonLayout.DEVELOPER, s"predict_onnx: created session for $modelLocation in ${elapsedMillis(start)}ms")
      if (logger.isDebugEnabled) logger.debug(JsonLayout.DEVELOPER, s"predict_onnx: session for $modelLocation has inputs ${session.getInputInfo} and outputs ${session.getOutputInfo}")
      new Entry(modelLocation, session, options, modelFile, isTemp)
    } catch {
      case e: Throwable =>
        logger.warn(JsonLayout.DEVELOPER, s"predict_onnx: failed to create session for $modelLocation from $modelFile", e)
        options.close()
        if (isTemp) deleteTempFile(modelFile)
        throw e
    }
  }

  private def elapsedMillis(startNanos: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
}
