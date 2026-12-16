package org.openeo.geotrellis.layers

import geotrellis.proj4.{CRS, LatLng}
import geotrellis.vector.{Extent, Geometry}
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.openeo.opensearch.OpenSearchResponses.Feature

import java.time.ZonedDateTime

class FeatureGeometryRefinementTest {

  private val id = "S2B_MSIL2A_20250218T105009_R051_T31UFS_20250218T131407"
  private val utm31n = CRS.fromEpsgCode(32631)

  // Footprint from the Planetary Computer STAC item, in lat/lon.
  private val stacGeometry: Geometry = {
    val coords = Seq(
      (5.8528435, 51.2223971), (5.8529833, 51.2226759), (5.8534566, 51.2225727), (5.8535489, 51.2227569),
      (5.8641206, 51.2202473), (5.8674028, 51.2195316), (5.8673744, 51.2194749), (5.8678188, 51.2193694),
      (5.8676827, 51.2190972), (5.9730016, 51.1944007), (6.0026158, 51.1873708), (5.9685749, 50.6558869),
      (5.9217829, 50.5628614), (5.8549108, 50.4281496), (4.4087151, 50.4552722), (4.4388768, 51.4423523),
      (4.8571421, 51.4343987), (4.8694026, 51.4320026), (4.8690801, 51.4313146), (5.1815808, 51.3683235),
      (5.1820577, 51.3686271), (5.1992727, 51.3649202), (5.2676307, 51.3502003), (5.5351872, 51.2923876),
      (5.5349039, 51.2918149), (5.8528435, 51.2223971)
    )
    import geotrellis.vector.{Point, Polygon}
    Polygon(coords.map { case (x, y) => Point(x, y) })
  }

  private def feature(rasterExtent: Option[Extent], geometry: Option[Geometry] = Some(stacGeometry)): Feature =
    Feature(id = id, bbox = Extent(4.4087151, 50.4281496, 6.0026158, 51.4423523),
      nominalDate = ZonedDateTime.parse("2025-02-18T10:50:09Z"), links = Array(), resolution = Some(10.0),
      geometry = geometry, crs = Some(utm31n), rasterExtent = rasterExtent)

  private val nanGeometry: Geometry = {
    import geotrellis.vector.{Point, Polygon}
    Polygon(Seq(Point(5.0, 51.0), Point(Double.NaN, 51.0), Point(5.5, 51.4), Point(5.0, 51.0)))
  }

  @Test
  def usesGeometryWhenAvailable(): Unit = {
    val rasterExtent = Extent(600000, 5590200, 709800, 5700000)
    val refined = FileLayerProvider.refineFeatureGeometry(feature(Some(rasterExtent))).geometry.get
    val env = refined.getEnvelopeInternal
    val stacEnv = stacGeometry.getEnvelopeInternal
    assertEquals(stacEnv.getMinX, env.getMinX, 1e-6)
    assertEquals(stacEnv.getMaxX, env.getMaxX, 1e-6)
    assertEquals(stacEnv.getMinY, env.getMinY, 1e-6)
    assertEquals(stacEnv.getMaxY, env.getMaxY, 1e-6)
  }

  @Test
  def fallsBackToRasterExtentWhenGeometryFails(): Unit = {
    val rasterExtent = Extent(600000, 5590200, 709800, 5700000)
    val refined = FileLayerProvider.refineFeatureGeometry(feature(Some(rasterExtent), Some(nanGeometry))).geometry.get
    val expected = rasterExtent.reproject(utm31n, LatLng)
    val env = refined.getEnvelopeInternal
    assertEquals(expected.xmin, env.getMinX, 1e-6)
    assertEquals(expected.xmax, env.getMaxX, 1e-6)
    assertEquals(expected.ymin, env.getMinY, 1e-6)
    assertEquals(expected.ymax, env.getMaxY, 1e-6)
  }

  @Test
  def keepsOriginalGeometryWhenEverythingFails(): Unit = {
    val result = FileLayerProvider.refineFeatureGeometry(feature(None, Some(nanGeometry)))
    assertEquals(nanGeometry.getNumPoints, result.geometry.get.getNumPoints)
  }
}
