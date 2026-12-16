package org.openeo.sar.provider

import geotrellis.proj4.LatLng
import geotrellis.raster.{CellSize, FloatConstantNoDataCellType}
import geotrellis.vector.{Extent, ProjectedExtent}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test
import org.openeo.geotrellis.layers.provider.RasterSourceDefinition
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}
import org.openeo.sar.metadata.Polarisation.{HH, HV}
import org.openeo.sar.provider.Sentinel1GrdRasterSourceProvider.sourceBandIndex
import org.openeo.sar.{SarBands, SarProcessingConfig}

import java.net.URI
import java.time.ZonedDateTime

class Sentinel1GrdRasterSourceProviderTest {
  private val safeRoot = URI.create("s3://eodata/S1B_IW_GRDH_1SDV_TEST.SAFE")
  private def measurement(pol: String) = s"$safeRoot/measurement/s1b-iw-grd-$pol-20191010t060611-001-cog.tiff"

  private val annotation = s"$safeRoot/annotation/s1b-iw-grd-vv-20191010t060611-001.xml"

  private def bandIndex(dataPath: String, bandName: String = null, assetBandNames: Option[Seq[String]] = None,
                        bandIndex: Int = 0, config: SarProcessingConfig = SarProcessingConfig()): Int =
    sourceBandIndex(dataPath, bandName, assetBandNames, bandIndex, config)

  @Test
  def resolvesPolarisationFromMeasurementPath(): Unit = {
    assertEquals(1, bandIndex(measurement("vh")))
    assertEquals(0, bandIndex(measurement("vv")))
    assertEquals(0, bandIndex(measurement("VV").toUpperCase))
    // the path takes precedence over band metadata
    assertEquals(1, bandIndex(measurement("vh"), bandName = "VV"))
  }

  @Test
  def resolvesSafeRootFromBandName(): Unit = {
    assertEquals(1, bandIndex(safeRoot.toString, bandName = "VH"))
    assertEquals(0, bandIndex(safeRoot.toString, bandName = "sigma0_vv"))
    assertEquals(2, bandIndex(safeRoot.toString, bandName = "HH"))
    assertEquals(3, bandIndex(safeRoot.toString, bandName = "hv"))
  }

  @Test
  def resolvesSafeRootFromAssetBandNames(): Unit = {
    // the asset's band index is mapped through its band name
    assertEquals(1, bandIndex(safeRoot.toString, bandName = "B1", assetBandNames = Some(Seq("VV", "VH")), bandIndex = 1))
    assertEquals(0, bandIndex(safeRoot.toString, bandName = "B0", assetBandNames = Some(Seq("VV", "VH")), bandIndex = 0))
  }

  @Test
  def failsWhenPolarisationCannotBeDetermined(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(s"$safeRoot/measurement/unknown.tiff"))
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(safeRoot.toString, bandName = "angle"))
    // "vvx" is not a polarisation token
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(safeRoot.toString, bandName = "vvx"))
  }

  @Test
  def resolvesComputedBandsBeforeThePathsPolarisation(): Unit = {
    val all = SarProcessingConfig(shadowLayoverMask = true, localIncidenceAngle = true, ellipsoidIncidenceAngle = true)
    // fixed layout: VV, VH, HH, HV, mask, contributing_area, local_incidence_angle, ellipsoid_incidence_angle, ...
    assertEquals(4, bandIndex(annotation, "mask", config = all))
    assertEquals(4, bandIndex(annotation, "MASK"))
    assertEquals(6, bandIndex(annotation, "local_incidence_angle", config = all))
    assertEquals(7, bandIndex(annotation, "ellipsoid_incidence_angle", config = all))
    assertEquals(8, bandIndex(annotation, "shadow_layover_mask", config = all))
    // the band name of the declaring asset identifies the computed band as well
    assertEquals(4, bandIndex(annotation, null, Some(Seq("local_incidence_angle", "mask")), bandIndex = 1, config = all))
    // polarisation bands are unaffected
    assertEquals(0, bandIndex(measurement("vv"), "vv", config = all))
  }

  @Test
  def failsOnComputedBandNotEnabled(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(annotation, "local_incidence_angle"))
    assertThrows(classOf[IllegalArgumentException], () => bandIndex(annotation, "contributing_area"))
  }

  @Test
  def mapsFixedLayoutToBackendBands(): Unit = {
    val config = SarProcessingConfig(localIncidenceAngle = true, shadowLayoverMask = true)
    // backend layout for an HH/HV scene: HH, HV, local_incidence_angle, mask, shadow/layover
    val backend = (0 until SarBands.count).map(SarBands.backendIndex(_, Seq(HH, HV), config))
    assertEquals(Seq(None, None, Some(0), Some(1), Some(3), None, Some(2), None, Some(4), None), backend)
  }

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

  @Test
  def recognizesProductAnnotationLinksWithoutStandardCollectionId(): Unit = {
    val provider = new Sentinel1GrdRasterSourceProvider(processor = null)
    Seq(null, "custom-sentinel-collection").foreach { collectionId =>
      assertEquals(true, provider.canProcess(annotationDefinition(collectionId)))
    }
    assertEquals(false, provider.canProcess(annotationDefinition("other-collection", productTitle = "other-asset")))
  }

  private def annotationDefinition(collectionId: String, productTitle: String = "schema-product-vv"): RasterSourceDefinition = {
    val links = Array(
      Link(href = URI.create(s"$safeRoot/annotation/iw-vv.xml?token=example"), title = Some(productTitle),
        bandNames = Some(Seq("vv", "local_incidence_angle", "mask"))),
      Link(href = URI.create(s"$safeRoot/annotation/calibration/measurement/calibration-vv.xml"), title = Some("schema-calibration-vv")),
      Link(href = URI.create(s"$safeRoot/annotation/noise/measurement/noise-vv.xml"), title = Some("schema-noise-vv")),
      Link(href = URI.create(measurement("vv")), title = Some("vv"), bandNames = Some(Seq("vv")))
    )
    val feature = Feature(
      id = "S1B_IW_GRDH_1SDV_TEST",
      bbox = Extent(3.0, 51.0, 4.0, 52.0),
      nominalDate = ZonedDateTime.parse("2020-06-06T06:06:12Z"),
      links = links,
      resolution = None,
      collectionId = collectionId
    )
    RasterSourceDefinition(
      link = links(0),
      bandIndex = 0,
      feature = feature,
      rootPath = null,
      targetCellType = None,
      targetExtent = ProjectedExtent(Extent(3.0, 51.0, 4.0, 52.0), LatLng),
      featureExtentInLayout = None,
      targetResolution = None,
      maxResolution = CellSize(1.0, 1.0),
      datacubeParams = None,
      experimental = false,
      bandName = "mask",
      softErrors = false
    )
  }
}
