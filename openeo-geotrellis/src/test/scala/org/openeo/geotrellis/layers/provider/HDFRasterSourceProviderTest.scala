package org.openeo.geotrellis.layers.provider

import geotrellis.proj4.LatLng
import geotrellis.raster.CellSize
import geotrellis.vector.{Extent, ProjectedExtent}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}

import java.net.URI
import java.time.ZonedDateTime

class HDFRasterSourceProviderTest {

  private def makeDefinition(
    collectionId: String,
    bandName: String,
    href: String = "/vsis3/EODATA/TerraAqua/MODIS/MCD12Q2.061/2025/01/01/sample.hdf",
  ): RasterSourceDefinition = {
    val bbox = Extent(0.0, 0.0, 1.0, 1.0)
    val link = Link(URI.create(href), title = Some("data"))
    val feature = Feature(
      id = "sample",
      bbox = bbox,
      nominalDate = ZonedDateTime.parse("2025-01-01T00:00:00Z"),
      links = Array(link),
      resolution = Some(500.0),
      collectionId = collectionId,
    )
    RasterSourceDefinition(
      link = link,
      bandIndex = 0,
      feature = feature,
      rootPath = null,
      targetCellType = None,
      targetExtent = ProjectedExtent(bbox, LatLng),
      featureExtentInLayout = None,
      targetResolution = Some(CellSize(500.0, 500.0)),
      maxResolution = CellSize(500.0, 500.0),
      datacubeParams = None,
      experimental = false,
      bandName = bandName,
      softErrors = false,
    )
  }

  @Test
  def testCanProcess(): Unit = {
    assertTrue(HDFRasterSourceProvider.canProcess(makeDefinition("modis-terra-mod10a1", "NDSI_Snow_Cover")))
    assertFalse(HDFRasterSourceProvider.canProcess(makeDefinition("sentinel-2-l2a", "B04", href = "/vsis3/eodata/B04.jp2")))
  }

  @Test
  def testGdalDataPathForMcd12q2AndPathNormalization(): Unit = {
    val defn = makeDefinition(
      collectionId = "modis-terraaqua-mcd12q2",
      bandName = "NumCycles",
      href = "/vsis3/EODATA/TerraAqua/MODIS/MCD12Q2.061/2025/01/01/sample.hdf",
    )
    assertEquals(
      "HDF4_EOS:EOS_GRID:/vsis3/eodata/TerraAqua/MODIS/MCD12Q2.061/2025/01/01/sample.hdf:MCD12Q2:NumCycles",
      HDFRasterSourceProvider.gdalDataPath(defn),
    )

    val httpsDefn = makeDefinition(
      collectionId = "modis-terra-mod10a1",
      bandName = "NDSI_Snow_Cover",
      href = "https://example.org/MOD10A1.hdf",
    )
    assertEquals(
      "HDF4_EOS:EOS_GRID:/vsicurl/https://example.org/MOD10A1.hdf:MOD_Grid_Snow_500m:NDSI_Snow_Cover",
      HDFRasterSourceProvider.gdalDataPath(httpsDefn),
    )
  }

  @Test
  def testAllCdseModisCollectionsMapped(): Unit = {
    val expectedCollections = Seq(
      "modis-aqua-myd09a1",
      "modis-aqua-myd09q1",
      "modis-aqua-myd10a1",
      "modis-aqua-myd10a2",
      "modis-aqua-myd11a1",
      "modis-aqua-myd11a2",
      "modis-aqua-myd13a1",
      "modis-aqua-myd13a2",
      "modis-aqua-myd13q1",
      "modis-aqua-myd14a1",
      "modis-aqua-myd14a2",
      "modis-aqua-myd15a2h",
      "modis-aqua-myd16a3gf",
      "modis-aqua-myd17a2h",
      "modis-aqua-myd17a2hgf",
      "modis-aqua-myd17a3hgf",
      "modis-aqua-myd21a2",
      "modis-terra-mod09a1",
      "modis-terra-mod09q1",
      "modis-terra-mod10a1",
      "modis-terra-mod10a2",
      "modis-terra-mod11a1",
      "modis-terra-mod11a2",
      "modis-terra-mod13a1",
      "modis-terra-mod13a2",
      "modis-terra-mod13q1",
      "modis-terra-mod14a1",
      "modis-terra-mod14a2",
      "modis-terra-mod15a2h",
      "modis-terra-mod16a2gf",
      "modis-terra-mod16a3gf",
      "modis-terra-mod17a2h",
      "modis-terra-mod17a2hgf",
      "modis-terra-mod17a3hgf",
      "modis-terra-mod21a2",
      "modis-terraaqua-mcd12q1",
      "modis-terraaqua-mcd12q2",
      "modis-terraaqua-mcd15a2h",
      "modis-terraaqua-mcd15a3h",
      "modis-terraaqua-mcd43a4",
      "modis-terraaqua-mcd64a1",
    )

    assertEquals(41, expectedCollections.distinct.size)
    expectedCollections.foreach { cid =>
      val path = HDFRasterSourceProvider.gdalDataPath(makeDefinition(cid, "band0"))
      assertTrue(path.startsWith("HDF4_EOS:EOS_GRID:"), s"Unexpected GDAL path for $cid: $path")
      assertTrue(path.endsWith(":band0"), s"Missing band suffix for $cid: $path")
    }
  }

  @Test
  def testUnsupportedCollectionThrows(): Unit = {
    assertThrows(
      classOf[NotImplementedError],
      () => HDFRasterSourceProvider.gdalDataPath(makeDefinition("unknown-hdf-collection", "band0")),
    )
  }

  @Test
  def testWarpOptionsDisablesAlignTargetPixels(): Unit = {
    val defn = makeDefinition("modis-terra-mod11a1", "LST_Day_1km")
    val opts = HDFRasterSourceProvider.warpOptions(defn)
    assertFalse(opts.alignTargetPixels)
    assertEquals(Some(defn.theResolution), opts.cellSize)
    assertEquals(Some(defn.targetExtent.crs), opts.targetCRS)
    assertEquals(Some(defn.targetExtent.extent), opts.te)
  }
}
