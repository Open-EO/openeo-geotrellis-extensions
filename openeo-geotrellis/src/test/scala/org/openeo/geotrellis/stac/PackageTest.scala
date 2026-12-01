package org.openeo.geotrellis.stac

import geotrellis.raster._
import geotrellis.vector.{Extent, ProjectedExtent}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments.arguments
import org.junit.jupiter.params.provider.{Arguments, MethodSource}

import java.util.stream.{Stream => JStream}

object PackageTest {
  def mapsCellTypesToStacDataTypesParams: JStream[Arguments] = JStream.of(
    arguments(BitCellType, "uint8"),
    arguments(ByteConstantNoDataCellType, "int8"),
    arguments(ByteCellType, "int8"),
    arguments(ByteUserDefinedNoDataCellType(3), "int8"),
    arguments(UByteConstantNoDataCellType, "uint8"),
    arguments(UByteCellType, "uint8"),
    arguments(UByteUserDefinedNoDataCellType(3), "uint8"),
    arguments(ShortConstantNoDataCellType, "int16"),
    arguments(ShortCellType, "int16"),
    arguments(ShortUserDefinedNoDataCellType(3), "int16"),
    arguments(UShortConstantNoDataCellType, "uint16"),
    arguments(UShortCellType, "uint16"),
    arguments(UShortUserDefinedNoDataCellType(3), "uint16"),
    arguments(IntConstantNoDataCellType, "int32"),
    arguments(IntCellType, "int32"),
    arguments(IntUserDefinedNoDataCellType(3), "int32"),
    arguments(FloatConstantNoDataCellType, "float32"),
    arguments(FloatCellType, "float32"),
    arguments(FloatUserDefinedNoDataCellType(3.0f), "float32"),
    arguments(DoubleConstantNoDataCellType, "float64"),
    arguments(DoubleCellType, "float64"),
    arguments(DoubleUserDefinedNoDataCellType(3.0), "float64")
  )
}

class PackageTest {
  @ParameterizedTest
  @MethodSource(Array("mapsCellTypesToStacDataTypesParams"))
  def mapsCellTypesToStacDataTypes(cellType: CellType, expected: String): Unit = {
    assertEquals(expected, asset(cellType).dataType)
  }

  private def asset(cellType: CellType): Asset = Asset("asset", cellType, MediaType.GeoTiff)

  @Test
  def exposesNodataOnlyForCellTypesThatDefineIt(): Unit = {
    assertEquals(ByteConstantNoDataCellType.noDataValue, asset(ByteConstantNoDataCellType).nodata)
    assertEquals(3.toByte, asset(ByteUserDefinedNoDataCellType(3)).nodata)
    assertEquals(255, asset(UByteUserDefinedNoDataCellType(-1)).nodata)
    assertEquals(65535, asset(UShortUserDefinedNoDataCellType(-1)).nodata)
    assertTrue(asset(FloatConstantNoDataCellType).nodata.floatValue().isNaN)
    assertTrue(asset(DoubleConstantNoDataCellType).nodata.doubleValue().isNaN)
    assertNull(asset(ByteCellType).nodata)
    assertNull(asset(BitCellType).nodata)
  }

  @Test
  def itemIsStacFeatureInLatLngWithAssetInNativeCrs(): Unit = {
    val b04Statistics = new java.util.HashMap[String, Any]()
    b04Statistics.put("minimum", 0.0)
    val fullAsset = Asset("openEO_2020-01-01Z.tif", FloatConstantNoDataCellType, MediaType.GeoTiff,
      bandNames = Seq("B04", "B08"),
      bandStatistics = Map("B04" -> b04Statistics),
      shape = Array(256, 512))

    val item = Item("id", datetime = null,
      projectedExtent = ProjectedExtent(Extent(500000, 5000000, 600000, 5100000), geotrellis.proj4.CRS.fromEpsgCode(32631)),
      assets = java.util.Collections.singletonMap("openEO", fullAsset),
      startDatetime = "2020-01-01T00:00:00Z", endDatetime = "2020-01-10T00:00:00Z")
    val stac = item.toStacMap
    assertEquals("Feature", stac.get("type"))
    val props = stac.get("properties").asInstanceOf[java.util.Map[String, Any]]
    assertTrue(props.containsKey("datetime"))
    assertNull(props.get("datetime"))
    assertEquals("2020-01-01T00:00:00Z", props.get("start_datetime"))
    assertEquals("2020-01-10T00:00:00Z", props.get("end_datetime"))
    val bbox = stac.get("bbox").asInstanceOf[java.util.List[Double]]
    assertTrue(bbox.get(0) > -1.0 && bbox.get(0) < 5.0)

    val assets = stac.get("assets").asInstanceOf[java.util.Map[String, Any]]
    assertEquals(java.util.Collections.singleton("openEO"), assets.keySet())
    val stacAsset = assets.get("openEO").asInstanceOf[java.util.Map[String, Any]]
    assertEquals("openEO_2020-01-01Z.tif", stacAsset.get("href"))
    assertEquals(MediaType.GeoTiff, stacAsset.get("type"))
    assertEquals(java.util.Arrays.asList("data"), stacAsset.get("roles"))
    assertEquals("float32", stacAsset.get("data_type"))
    assertEquals("nan", stacAsset.get("nodata"))

    val bands = stacAsset.get("bands").asInstanceOf[java.util.List[java.util.Map[String, Any]]]
    assertEquals(2, bands.size())
    assertEquals("B04", bands.get(0).get("name"))
    assertEquals(b04Statistics, bands.get(0).get("statistics"))
    assertEquals("B08", bands.get(1).get("name"))
    assertFalse(bands.get(1).containsKey("statistics"))
    assertEquals(bands, stacAsset.get("raster:bands"))

    // proj:* describe the asset in the native CRS, unlike the item's LatLng bbox
    assertEquals(32631, stacAsset.get("proj:epsg"))
    assertArrayEquals(Array(500000.0, 5000000.0, 600000.0, 5100000.0), stacAsset.get("proj:bbox").asInstanceOf[Array[Double]], 0.0)
    assertArrayEquals(Array(256, 512), stacAsset.get("proj:shape").asInstanceOf[Array[Int]])
  }

  @Test
  def itemGeometryHasCounterClockwiseExteriorRing(): Unit = {
    for (crs <- Seq(geotrellis.proj4.LatLng, geotrellis.proj4.CRS.fromEpsgCode(32631))) {
      val extent = if (crs == geotrellis.proj4.LatLng) Extent(0, 0, 4, 4) else Extent(500000, 5000000, 600000, 5100000)
      val geometry = Item("id", datetime = null, projectedExtent = ProjectedExtent(extent, crs),
        assets = java.util.Collections.singletonMap("openEO", asset(FloatCellType))).toStacMap
        .get("geometry").asInstanceOf[java.util.Map[String, Any]]
      val ring = geometry.get("coordinates").asInstanceOf[java.util.List[java.util.List[java.util.List[Double]]]].get(0)
      assertEquals(5, ring.size())
      assertEquals(ring.get(0), ring.get(4))

      // shoelace formula: positive for counter-clockwise
      val signedArea = (0 until 4).map { i =>
        val (a, b) = (ring.get(i), ring.get(i + 1))
        a.get(0) * b.get(1) - b.get(0) * a.get(1)
      }.sum
      assertTrue(signedArea > 0, s"exterior ring should be counter-clockwise for $crs")
    }
  }

  private def itemProperties(startDatetime: String, endDatetime: String): java.util.Map[String, Any] =
    Item("id", datetime = null, projectedExtent = ProjectedExtent(Extent(0, 0, 1, 1), geotrellis.proj4.LatLng),
      assets = java.util.Collections.singletonMap("openEO", asset(FloatCellType)),
      startDatetime = startDatetime, endDatetime = endDatetime).properties

  @Test
  def itemWithoutDatesHasNullDatetime(): Unit = {
    val props = itemProperties(null, null)
    assertFalse(props.containsKey("datetime"))
    assertFalse(props.containsKey("start_datetime"))
    assertFalse(props.containsKey("end_datetime"))
  }

  @Test
  def itemWithHalfOpenExtentUsesKnownDate(): Unit = {
    assertEquals("2020-01-01T00:00:00Z", itemProperties("2020-01-01T00:00:00Z", null).get("datetime"))
    assertEquals("2020-01-10T00:00:00Z", itemProperties(null, "2020-01-10T00:00:00Z").get("datetime"))
    assertFalse(itemProperties("2020-01-01T00:00:00Z", null).containsKey("start_datetime"))
  }

  @Test
  def itemWithSingleDateUsesItAsDatetime(): Unit = {
    val props = itemProperties("2020-01-01T00:00:00Z", "2020-01-01T00:00:00Z")
    assertEquals("2020-01-01T00:00:00Z", props.get("datetime"))
    assertFalse(props.containsKey("start_datetime"))
  }
}
