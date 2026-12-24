package org.openeo.geotrellis.layers.raster_source

import geotrellis.util.{FileRangeReader, RangeReader}

import java.net.URI
import java.nio.file.{Files, Path, Paths}

/**
 * Shared path normalization and [[RangeReader]] opening helpers for JVM raster sources.
 *
 * Accepts standard URIs (`s3://`, `http://`, `https://`, `file://`), plain local filesystem paths,
 * and legacy GDAL virtual filesystem paths (`/vsis3/...`, `/vsicurl/...`).
 */
object RangeReaderUtils {

  private val VsiS3Prefix = "/vsis3/"
  private val VsiCurlPrefix = "/vsicurl/"

  def normalizePath(path: String): String = {
    if (path == null) return null
    val trimmed = path.trim
    val lower = trimmed.toLowerCase
    if (lower.startsWith(VsiS3Prefix)) {
      val rest = trimmed.substring(VsiS3Prefix.length)
      val normalizedBucket =
        if (rest.startsWith("EODATA/")) "eodata/" + rest.substring("EODATA/".length)
        else rest
      "s3://" + normalizedBucket
    } else if (lower.startsWith(VsiCurlPrefix)) {
      trimmed.substring(VsiCurlPrefix.length)
    } else if (lower.startsWith("s3:/") && !lower.startsWith("s3://")) {
      "s3://" + trimmed.substring(4)
    } else {
      trimmed
    }
  }

  def isRemote(path: String): Boolean = {
    val normalized = normalizePath(path)
    if (normalized == null) false
    else {
      val lower = normalized.toLowerCase
      lower.startsWith("s3://") || lower.startsWith("http://") || lower.startsWith("https://")
    }
  }

  def isS3(path: String): Boolean = {
    val normalized = normalizePath(path)
    normalized != null && normalized.toLowerCase.startsWith("s3://")
  }

  def isHttp(path: String): Boolean = {
    val normalized = normalizePath(path)
    if (normalized == null) false
    else {
      val lower = normalized.toLowerCase
      lower.startsWith("http://") || lower.startsWith("https://")
    }
  }

  def toLocalPath(path: String): Path = {
    val normalized = normalizePath(path)
    if (normalized.toLowerCase.startsWith("file:")) Paths.get(URI.create(normalized))
    else Paths.get(normalized)
  }

  def openRangeReader(path: String): RangeReader = {
    val normalized = normalizePath(path)
    if (isRemote(normalized)) {
      RangeReader(URI.create(normalized))
    } else {
      FileRangeReader(toLocalPath(normalized).toFile)
    }
  }

  def readAllBytes(path: String): Array[Byte] = {
    val normalized = normalizePath(path)
    if (isRemote(normalized)) {
      val rr = RangeReader(URI.create(normalized))
      val len = rr.totalLength
      if (len > Int.MaxValue) {
        throw new IllegalArgumentException(s"Remote resource too large to read into memory ($len bytes): $normalized")
      }
      rr.readRange(0L, len.toInt)
    } else {
      Files.readAllBytes(toLocalPath(normalized))
    }
  }
}
