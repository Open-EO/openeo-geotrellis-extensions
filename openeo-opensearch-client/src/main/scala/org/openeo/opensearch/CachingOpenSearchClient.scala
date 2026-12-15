package org.openeo.opensearch

import geotrellis.proj4.LatLng
import geotrellis.vector.{Extent, Geometry, ProjectedExtent}
import org.openeo.opensearch.OpenSearchResponses.{Feature, FeatureCollection}
import org.slf4j.LoggerFactory

import java.time.ZonedDateTime
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList}
import java.util.concurrent.atomic.AtomicLong
import scala.collection.Map
import scala.jdk.CollectionConverters._

/**
 * Thread-safe, per-job cache of OpenSearch/STAC feature lookups shared across shards.
 *
 * When a sharded job first evaluates the global extent, the resulting features are stored here.
 * Subsequent per-shard queries whose bounding box is covered by a cached lookup are answered
 * in memory by filtering cached features spatially, avoiding repeated catalog HTTP requests.
 */
class OpenSearchFeatureCache {
  import OpenSearchFeatureCache._

  private val productEntries = new ConcurrentHashMap[QueryKey, CopyOnWriteArrayList[CachedEntry]]()
  private val collectionsCache = new ConcurrentHashMap[String, Seq[Feature]]()
  private val hits = new AtomicLong(0L)
  private val misses = new AtomicLong(0L)

  def cacheHits: Long = hits.get()
  def cacheMisses: Long = misses.get()

  private[opensearch] def getOrQueryProducts(
    sourceKey: String,
    delegate: OpenSearchClient,
    collectionId: String,
    dateRange: Option[(ZonedDateTime, ZonedDateTime)],
    bbox: ProjectedExtent,
    attributeValues: Map[String, Any],
    correlationId: String,
    processingLevel: String,
  ): Seq[Feature] = {
    if (bbox == null) {
      return delegate.getProducts(collectionId, dateRange, bbox, attributeValues, correlationId, processingLevel)
    }

    val queryKey = QueryKey(sourceKey, collectionId, dateRange, attributeValues.toMap, processingLevel)
    val queryLatLng = toLatLng(bbox)
    val entries = productEntries.get(queryKey)

    if (entries != null) {
      val covering = entries.asScala.find(_.covers(bbox, queryLatLng))
      if (covering.isDefined) {
        hits.incrementAndGet()
        val queryGeom = queryLatLng.toPolygon()
        val filtered = covering.get.features.filter(featureIntersects(_, queryLatLng, queryGeom))
        logger.debug(
          s"OpenSearchFeatureCache hit for $collectionId ($sourceKey): " +
            s"${filtered.size}/${covering.get.features.size} features intersect shard $bbox"
        )
        return filtered
      }
    }

    misses.incrementAndGet()
    val features = delegate.getProducts(collectionId, dateRange, bbox, attributeValues, correlationId, processingLevel)
    val list = productEntries.computeIfAbsent(queryKey, _ => new CopyOnWriteArrayList[CachedEntry]())
    list.add(CachedEntry(bbox, queryLatLng, features))
    logger.debug(s"OpenSearchFeatureCache miss for $collectionId ($sourceKey): cached ${features.size} features for $bbox")
    features
  }

  private[opensearch] def getOrQueryCollections(
    sourceKey: String,
    delegate: OpenSearchClient,
    correlationId: String,
  ): Seq[Feature] = {
    collectionsCache.computeIfAbsent(sourceKey, _ => delegate.getCollections(correlationId))
  }
}

object OpenSearchFeatureCache {
  private val logger = LoggerFactory.getLogger(classOf[OpenSearchFeatureCache])

  private case class QueryKey(
    sourceKey: String,
    collectionId: String,
    dateRange: Option[(ZonedDateTime, ZonedDateTime)],
    attributeValues: scala.collection.immutable.Map[String, Any],
    processingLevel: String,
  )

  private case class CachedEntry(bbox: ProjectedExtent, bboxLatLng: Extent, features: Seq[Feature]) {
    def covers(query: ProjectedExtent, queryLatLng: Extent): Boolean = {
      if (bbox.crs == query.crs) {
        val eps = if (bbox.crs == LatLng) 1e-6 else 1e-3
        extentCovers(bbox.extent, query.extent, eps)
      } else {
        extentCovers(bboxLatLng, queryLatLng, 1e-6)
      }
    }
  }

  private def toLatLng(pe: ProjectedExtent): Extent =
    if (pe.crs == LatLng) pe.extent else pe.reproject(LatLng)

  private def extentCovers(outer: Extent, inner: Extent, eps: Double): Boolean =
    inner.xmin >= outer.xmin - eps &&
      inner.ymin >= outer.ymin - eps &&
      inner.xmax <= outer.xmax + eps &&
      inner.ymax <= outer.ymax + eps

  private def featureIntersects(feature: Feature, queryLatLng: Extent, queryGeom: Geometry): Boolean = {
    if (feature.bbox == null) {
      true
    } else if (!feature.bbox.intersects(queryLatLng)) {
      false
    } else {
      feature.geometry match {
        case Some(geom) =>
          try geom.intersects(queryGeom)
          catch { case _: Exception => true }
        case None => true
      }
    }
  }
}

/**
 * [[OpenSearchClient]] wrapper backed by a shared [[OpenSearchFeatureCache]].
 *
 * Delegates uncached queries (or queries extending outside cached bounding boxes) to `delegate`,
 * and serves sub-extent shard queries from the cached global results.
 */
class CachingOpenSearchClient(
  val delegate: OpenSearchClient,
  val cache: OpenSearchFeatureCache,
  val sourceKey: String,
) extends OpenSearchClient {

  override def getProducts(
    collectionId: String,
    dateRange: Option[(ZonedDateTime, ZonedDateTime)],
    bbox: ProjectedExtent,
    attributeValues: Map[String, Any] = Map(),
    correlationId: String = "",
    processingLevel: String = "",
  ): Seq[Feature] = {
    cache.getOrQueryProducts(sourceKey, delegate, collectionId, dateRange, bbox, attributeValues, correlationId, processingLevel)
  }

  override protected def getProductsFromPage(
    collectionId: String,
    dateRange: Option[(ZonedDateTime, ZonedDateTime)],
    bbox: ProjectedExtent,
    attributeValues: Map[String, Any],
    correlationId: String,
    processingLevel: String,
    page: Int,
  ): FeatureCollection = {
    throw new UnsupportedOperationException("CachingOpenSearchClient delegates at getProducts() level")
  }

  override def getCollections(correlationId: String = ""): Seq[Feature] = {
    cache.getOrQueryCollections(sourceKey, delegate, correlationId)
  }

  override def equals(other: Any): Boolean = other match {
    case that: CachingOpenSearchClient => sourceKey == that.sourceKey && delegate == that.delegate
    case _ => false
  }

  override def hashCode(): Int = {
    31 * sourceKey.hashCode + delegate.hashCode()
  }
}
