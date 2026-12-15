package org.openeo.opensearch

import geotrellis.proj4.{CRS, LatLng}
import geotrellis.vector.{Extent, ProjectedExtent}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.openeo.opensearch.OpenSearchResponses.{Feature, FeatureCollection}

import java.time.ZonedDateTime
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.Map

class CachingOpenSearchClientTest {

  private class CountingOpenSearchClient(allFeatures: Seq[Feature]) extends OpenSearchClient {
    val productCalls = new AtomicInteger(0)
    val collectionCalls = new AtomicInteger(0)

    override def getProducts(
      collectionId: String,
      dateRange: Option[(ZonedDateTime, ZonedDateTime)],
      bbox: ProjectedExtent,
      attributeValues: Map[String, Any],
      correlationId: String,
      processingLevel: String,
    ): Seq[Feature] = {
      productCalls.incrementAndGet()
      val queryLatLng = if (bbox.crs == LatLng) bbox.extent else bbox.reproject(LatLng)
      allFeatures.filter(f => f.bbox == null || f.bbox.intersects(queryLatLng))
    }

    override protected def getProductsFromPage(
      collectionId: String,
      dateRange: Option[(ZonedDateTime, ZonedDateTime)],
      bbox: ProjectedExtent,
      attributeValues: Map[String, Any],
      correlationId: String,
      processingLevel: String,
      page: Int,
    ): FeatureCollection = ???

    override def getCollections(correlationId: String): Seq[Feature] = {
      collectionCalls.incrementAndGet()
      Seq(Feature("COL", Extent(0, 0, 10, 10), null, Array.empty, None))
    }

    override def equals(other: Any): Boolean = other match {
      case that: AnyRef => this eq that
      case _ => false
    }

    override def hashCode(): Int = System.identityHashCode(this)
  }

  private def feature(id: String, extent: Extent): Feature =
    Feature(id, extent, ZonedDateTime.parse("2021-01-05T00:00:00Z"), Array.empty, None)

  @Test
  def testResolvesGlobalExtentOnceAndFiltersShardsInMemory(): Unit = {
    val westFeat = feature("WEST", Extent(0.0, 0.0, 2.0, 4.0))
    val eastFeat = feature("EAST", Extent(2.5, 0.0, 4.0, 4.0))
    val sharedFeat = feature("SHARED", Extent(1.5, 1.5, 3.0, 3.0))
    val delegate = new CountingOpenSearchClient(Seq(westFeat, eastFeat, sharedFeat))
    val cache = new OpenSearchFeatureCache()

    val range = Some((ZonedDateTime.parse("2021-01-01T00:00:00Z"), ZonedDateTime.parse("2021-01-10T00:00:00Z")))
    val globalClient = new CachingOpenSearchClient(delegate, cache, "endpoint|stac")
    val globalResult = globalClient.getProducts("S2", range, ProjectedExtent(Extent(0.0, 0.0, 4.0, 4.0), LatLng))
    assertEquals(Seq("WEST", "EAST", "SHARED"), globalResult.map(_.id))
    assertEquals(1, delegate.productCalls.get())
    assertEquals(0L, cache.cacheHits)
    assertEquals(1L, cache.cacheMisses)

    // Subsequent per-shard clients (new wrapper instances sharing the same cache) hit the cache without querying delegate
    val shardWestClient = new CachingOpenSearchClient(delegate, cache, "endpoint|stac")
    val shardWest = shardWestClient.getProducts("S2", range, ProjectedExtent(Extent(0.0, 0.0, 2.0, 4.0), LatLng))
    assertEquals(Seq("WEST", "SHARED"), shardWest.map(_.id))

    val shardEastClient = new CachingOpenSearchClient(delegate, cache, "endpoint|stac")
    val shardEast = shardEastClient.getProducts("S2", range, ProjectedExtent(Extent(2.5, 0.0, 4.0, 4.0), LatLng))
    assertEquals(Seq("EAST", "SHARED"), shardEast.map(_.id))

    assertEquals(1, delegate.productCalls.get())
    assertEquals(2L, cache.cacheHits)
    assertEquals(1L, cache.cacheMisses)

    // Query extending outside the cached bbox falls back to delegate
    val outside = shardEastClient.getProducts("S2", range, ProjectedExtent(Extent(3.0, 0.0, 6.0, 4.0), LatLng))
    assertEquals(Seq("EAST", "SHARED"), outside.map(_.id))
    assertEquals(2, delegate.productCalls.get())
    assertEquals(2L, cache.cacheMisses)

    // getCollections is also cached per sourceKey
    assertEquals(1, globalClient.getCollections().size)
    assertEquals(1, shardWestClient.getCollections().size)
    assertEquals(1, delegate.collectionCalls.get())
  }

  @Test
  def testSameProjectedCrsContainmentAndGeometryFiltering(): Unit = {
    val crs = CRS.fromEpsgCode(32631)
    val globalExtent = ProjectedExtent(Extent(500000.0, 5600000.0, 520000.0, 5620000.0), crs)
    val globalLatLng = globalExtent.reproject(LatLng)
    val midX = (globalLatLng.xmin + globalLatLng.xmax) / 2.0

    val leftExtent = Extent(globalLatLng.xmin, globalLatLng.ymin, midX - 0.01, globalLatLng.ymax)
    val rightExtent = Extent(midX + 0.01, globalLatLng.ymin, globalLatLng.xmax, globalLatLng.ymax)
    val delegate = new CountingOpenSearchClient(Seq(
      feature("LEFT", leftExtent).copy(geometry = Some(leftExtent.toPolygon())),
      feature("RIGHT", rightExtent).copy(geometry = Some(rightExtent.toPolygon())),
    ))
    val cache = new OpenSearchFeatureCache()
    val client = new CachingOpenSearchClient(delegate, cache, "endpoint|creodias")

    val all = client.getProducts("S2", None, globalExtent)
    assertEquals(Seq("LEFT", "RIGHT"), all.map(_.id))

    val leftShard = ProjectedExtent(Extent(500000.0, 5600000.0, 505000.0, 5620000.0), crs)
    val leftRes = client.getProducts("S2", None, leftShard)
    assertEquals(Seq("LEFT"), leftRes.map(_.id))
    assertEquals(1, delegate.productCalls.get())
    assertEquals(1L, cache.cacheHits)
  }
}
