package org.openeo.sar.provider

import geotrellis.raster.FloatConstantNoDataCellType
import geotrellis.vector.Extent
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}
import org.openeo.sar.SarProcessingConfig
import org.openeo.sar.metadata.Polarisation.{VH, VV}
import org.openeo.sar.provider.Sentinel1GrdRasterSourceProvider.{computedBandName, polarisationBandIndex, requestedPolarisation, sceneBandIndex}

import java.net.URI
import java.time.ZonedDateTime

class Sentinel1GrdRasterSourceProviderTest {
  private val safeRoot = URI.create("s3://eodata/S1B_IW_GRDH_1SDV_TEST.SAFE")
  private def measurement(pol: String) = s"$safeRoot/measurement/s1b-iw-grd-$pol-20191010t060611-001-cog.tiff"

  private def bandIndex(dataPath: String, bandName: String = null, assetBandNames: Option[Seq[String]] = None,
                        bandIndex: Int = 0, scenePols: Seq[org.openeo.sar.metadata.Polarisation] = Seq(VH, VV)): Int =
    polarisationBandIndex(requestedPolarisation(dataPath, bandName, assetBandNames, bandIndex), dataPath, scenePols, safeRoot)

  @Test
  def resolvesPolarisationFromMeasurementPath(): Unit = {
    assertEquals(0, bandIndex(measurement("vh")))
    assertEquals(1, bandIndex(measurement("vv")))
    assertEquals(1, bandIndex(measurement("VV").toUpperCase))
    // the path takes precedence over band metadata
    assertEquals(0, bandIndex(measurement("vh"), bandName = "VV"))
  }

  @Test
  def resolvesSafeRootFromBandName(): Unit = {
    assertEquals(0, bandIndex(safeRoot.toString, bandName = "VH"))
    assertEquals(1, bandIndex(safeRoot.toString, bandName = "sigma0_vv"))
  }

  @Test
  def resolvesSafeRootFromAssetBandNames(): Unit = {
    // asset band order differs from the scene's: the asset's band index is mapped through its band name
    assertEquals(0, bandIndex(safeRoot.toString, bandName = "B1", assetBandNames = Some(Seq("VV", "VH")), bandIndex = 1))
    assertEquals(1, bandIndex(safeRoot.toString, bandName = "B0", assetBandNames = Some(Seq("VV", "VH")), bandIndex = 0))
  }

  @Test
  def failsWhenPolarisationCannotBeDetermined(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(s"$safeRoot/measurement/unknown.tiff"))
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(safeRoot.toString, bandName = "angle"))
    // "vvx" is not a polarisation token
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(safeRoot.toString, bandName = "vvx"))
  }

  @Test
  def failsOnPolarisationMissingFromScene(): Unit =
    assertThrows(classOf[IllegalStateException], () => bandIndex(measurement("vh"), scenePols = Seq(VV)))

  private val annotation = s"$safeRoot/annotation/s1b-iw-grd-vv-20191010t060611-001.xml"

  private def computedOrPolarisationIndex(dataPath: String, bandName: String, config: SarProcessingConfig,
                                          assetBandNames: Option[Seq[String]] = None, bandIndex: Int = 0): Int =
    sceneBandIndex(computedBandName(bandName, assetBandNames, bandIndex),
      requestedPolarisation(dataPath, bandName, assetBandNames, bandIndex), dataPath, config, Seq(VH, VV), safeRoot)

  @Test
  def resolvesComputedBandsBeforeThePathsPolarisation(): Unit = {
    val all = SarProcessingConfig(shadowLayoverMask = true, localIncidenceAngle = true, ellipsoidIncidenceAngle = true)
    // layout: VH, VV, ellipsoid angle, local angle, validity, shadow/layover mask
    assertEquals(2, computedOrPolarisationIndex(annotation, "ellipsoid_incidence_angle", all))
    assertEquals(3, computedOrPolarisationIndex(annotation, "local_incidence_angle", all))
    assertEquals(5, computedOrPolarisationIndex(annotation, "mask", all))
    // the band name of the declaring asset identifies the computed band as well
    assertEquals(5, computedOrPolarisationIndex(annotation, null, all,
      assetBandNames = Some(Seq("local_incidence_angle", "mask")), bandIndex = 1))
    // polarisation bands are unaffected
    assertEquals(1, computedOrPolarisationIndex(measurement("vv"), "vv", all))

    val maskOnly = SarProcessingConfig(shadowLayoverMask = true)
    // layout: VH, VV, validity, shadow/layover mask
    assertEquals(3, computedOrPolarisationIndex(annotation, "MASK", maskOnly))

    val angleOnly = SarProcessingConfig(localIncidenceAngle = true)
    assertEquals(2, computedOrPolarisationIndex(annotation, "local_incidence_angle", angleOnly))
  }

  @Test
  def failsOnComputedBandNotEnabled(): Unit =
    assertThrows(classOf[IllegalArgumentException],
      () => computedOrPolarisationIndex(annotation, "mask", SarProcessingConfig(localIncidenceAngle = true)))

  @Test
  def computedBandPlaceholdersAreFloat(): Unit = {
    val provider = new Sentinel1GrdRasterSourceProvider(processor = null)
    def feature(collectionId: String) = Feature(
      id = "S1B_IW_GRDH_1SDV_TEST", bbox = Extent(3.0, 51.0, 4.0, 52.0), nominalDate = ZonedDateTime.parse("2020-06-06T06:06:12Z"),
      links = Array("vv", "schema-calibration-vv", "schema-noise-vv").map(title =>
        Link(href = URI.create(s"$safeRoot/$title"), title = Some(title))),
      resolution = None, collectionId = collectionId)

    assertEquals(Some(FloatConstantNoDataCellType), provider.placeholderCellType("mask", feature("sentinel-1-grd"), None))
    assertEquals(None, provider.placeholderCellType("vv", feature("sentinel-1-grd"), None))
    // a "mask" band of another collection is left alone
    assertEquals(None, provider.placeholderCellType("mask", feature("other-collection"), None))
  }
}
