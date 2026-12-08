package org.openeo.geotrellis.zarr

import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey, TileLayerMetadata}
import geotrellis.proj4.CRS
import geotrellis.raster.{FloatConstantNoDataCellType, TileLayout}
import geotrellis.vector.Extent
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertNull}
import org.junit.jupiter.api.Test

import java.time.{ZoneOffset, ZonedDateTime}

class ZarrAttributesTest {

  private val start = ZonedDateTime.of(2021, 1, 5, 0, 0, 0, 0, ZoneOffset.UTC)
  private val end = ZonedDateTime.of(2021, 1, 7, 13, 4, 5, 0, ZoneOffset.UTC)

  private val metadata = TileLayerMetadata(
    FloatConstantNoDataCellType,
    LayoutDefinition(Extent(0, 0, 640, 640), TileLayout(5, 5, 64, 64)),
    Extent(0, 0, 640, 640),
    CRS.fromEpsgCode(32631),
    KeyBounds(SpaceTimeKey(0, 0, start), SpaceTimeKey(4, 4, end))
  )

  private def temporalInterval(attributes: java.util.Map[String, Object]): Array[String] = {
    val extent = attributes.get("extent").asInstanceOf[java.util.Map[String, Object]]
    val temporal = extent.get("temporal").asInstanceOf[java.util.Map[String, Object]]
    temporal.get("interval").asInstanceOf[Array[Array[String]]].head
  }

  @Test
  def testTemporalExtentFromTheMetadata(): Unit = {
    val attributes = new dataAttribute(metadata, metadata.extent, 320, 320, new ZarrOptions, hasTempDim = true).toMap
    assertArrayEquals(Array[Object]("2021-01-05T00:00:00Z", "2021-01-07T13:04:05Z"), temporalInterval(attributes).asInstanceOf[Array[Object]])
  }

  @Test
  def testTemporalExtentFromTheTimeAxis(): Unit = {
    val timeAxis = Array(end.toInstant.toEpochMilli, start.plusDays(1).toInstant.toEpochMilli)
    val attributes = new dataAttribute(metadata, metadata.extent, 320, 320, new ZarrOptions, hasTempDim = true, Some(timeAxis)).toMap
    assertArrayEquals(Array[Object]("2021-01-06T00:00:00Z", "2021-01-07T13:04:05Z"), temporalInterval(attributes).asInstanceOf[Array[Object]])
  }

  @Test
  def testNoTemporalExtentWithoutTimeDimension(): Unit = {
    val attributes = new dataAttribute(metadata, metadata.extent, 320, 320, new ZarrOptions, hasTempDim = false).toMap
    assertNull(attributes.get("extent").asInstanceOf[java.util.Map[String, Object]].get("temporal"))
  }

  @Test
  def testTimeUnits(): Unit = {
    assertEquals("milliseconds since 01/01/1970 - 00:00:00", new variableAttribute("time").toMap.get("units"))
    assertNull(new variableAttribute("x").toMap.get("units"))
  }
}
