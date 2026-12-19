package org.openeo.geotrellis.layers

import geotrellis.proj4.LatLng
import geotrellis.raster.geotiff.GeoTiffRasterSource
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.{ArrayTile, CellSize, ConvertTargetCellType, DefaultTarget, FloatConstantNoDataCellType, GridExtent, IntConstantNoDataCellType, MultibandTile, Raster, RasterMetadata, RasterSource, ResampleMethod, ResampleTarget, ShortConstantNoDataCellType, SourceName, StringName, TargetCellType, UByteArrayTile, UByteUserDefinedNoDataCellType, UShortArrayTile, UShortConstantNoDataCellType, UShortUserDefinedNoDataCellType, isNoData, resample}
import geotrellis.vector.Extent
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Test
import org.openeo.geotrellis.layers.raster_source.ValueOffsetRasterSource

class ValueOffsetRasterSourceTest {
  def getCornerPixelValue(rs: RasterSource): Int = rs.read().get._1.toArrayTile().band(0).get(5, 5)
  def getCornerPixelValueDouble(rs: RasterSource): Double = rs.read().get._1.toArrayTile().band(0).getDouble(5, 5)

  @Test
  def testOffset(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val tiffRs = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(tiffRs)
    val rs = new ValueOffsetRasterSource(tiffRs, 1, -1000)
    val newValue = getCornerPixelValue(rs)
    assertEquals(originalValue - 1000, newValue)
  }

  @Test
  def testOffsetConvert(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val tiffRs = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(tiffRs)
    val rs = new ValueOffsetRasterSource(tiffRs, 1, -1000)
    val newValue = getCornerPixelValue(rs.convert(ConvertTargetCellType(FloatConstantNoDataCellType)))
    assertEquals(originalValue - 1000, newValue)
  }

  @Test
  def testOffsetResample(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val tiffRs = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(tiffRs)
    val rs = new ValueOffsetRasterSource(tiffRs, 1, -1000)

    val newValue = getCornerPixelValue(rs.resample(
      DefaultTarget,
      resample.NearestNeighbor,
      OverviewStrategy.DEFAULT,
    ))
    assertEquals(originalValue - 1000, newValue)
  }

  @Test
  def testOffsetConvertAndResample(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val tiffRs = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(tiffRs)
    val rs = new ValueOffsetRasterSource(tiffRs, 1, -1000)

    val newValue = getCornerPixelValue(rs
      .resample(
        DefaultTarget,
        resample.NearestNeighbor,
        OverviewStrategy.DEFAULT,
      )
      .convert(ConvertTargetCellType(FloatConstantNoDataCellType))
    )
    assertEquals(originalValue - 1000, newValue)
  }

  @Test
  def testScaleOffsetConvertAndResample(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val tiffRs = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(tiffRs)
    val rs = new ValueOffsetRasterSource(tiffRs, 2, -1000)

    val newValue = getCornerPixelValue(rs
      .resample(
        DefaultTarget,
        resample.NearestNeighbor,
        OverviewStrategy.DEFAULT,
      )
      .convert(ConvertTargetCellType(FloatConstantNoDataCellType))
    )
    assertEquals(originalValue * 2 - 1000, newValue)
  }

  @Test
  def testScaleTypeConversion(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val originalRasterSource = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(originalRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(originalRasterSource, 0.2, 0)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(FloatConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals((originalValue * 0.2), offsetValue, 0.0001)
  }

  @Test
  def testBigOffsetTypeConversion(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val originalRasterSource = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(originalRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(originalRasterSource, 1, 1E13)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(FloatConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals((originalValue + 1E13), offsetValue, 1000000)
  }

  @Test
  def testNegativeOffsetTypeConversion(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val unsignedRasterSource = GeoTiffRasterSource(file.toString).convert(UShortConstantNoDataCellType)

    val originalValue = getCornerPixelValue(unsignedRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(unsignedRasterSource, 1, -10)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(ShortConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals((originalValue - 10), offsetValue)
  }

  @Test
  def testScaleTypeFloatNoConversion(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val originalRasterSource = GeoTiffRasterSource(file.toString).convert(FloatConstantNoDataCellType)

    val originalValue = getCornerPixelValue(originalRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(originalRasterSource, 2, -2000)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(FloatConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals(originalValue * 2 - 2000, offsetValue)
  }

  @Test
  def testBigOffsetTypeFloatNoConversion(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val originalRasterSource = GeoTiffRasterSource(file.toString).convert(FloatConstantNoDataCellType)

    val originalValue = getCornerPixelValue(originalRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(originalRasterSource, 1, 1E12)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(FloatConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals(originalValue + 1E12, offsetValue, 10000)
  }

  private def inMemoryRasterSource(tile: ArrayTile): RasterSource = {
    val rasterExtent = GridExtent[Long](Extent(0, 0, tile.cols, tile.rows), CellSize(1.0, 1.0))
    new RasterSource {
      override val name: SourceName = StringName("in-memory")
      override val crs = LatLng
      override val bandCount: Int = 1
      override val cellType = tile.cellType
      override val gridExtent: GridExtent[Long] = rasterExtent
      override val resolutions = List(rasterExtent.cellSize)
      override val metadata: RasterMetadata = new RasterMetadata {
        override def name = StringName("in-memory")
        override def crs = LatLng
        override def bandCount = 1
        override def cellType = tile.cellType
        override def gridExtent = rasterExtent
        override def resolutions = List(rasterExtent.cellSize)
        override def attributes = Map.empty
        override def attributesForBand(band: Int) = Map.empty
      }
      override val targetCellType: Option[TargetCellType] = None
      override def attributes: Map[String, String] = Map.empty
      override def attributesForBand(band: Int): Map[String, String] = Map.empty
      override def read(bounds: geotrellis.raster.GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] =
        Some(Raster(MultibandTile(tile), rasterExtent.extent))
      override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] =
        Some(Raster(MultibandTile(tile), rasterExtent.extent))
      override protected def reprojection(targetCRS: geotrellis.proj4.CRS, resampleTarget: ResampleTarget, method: ResampleMethod, strategy: OverviewStrategy): RasterSource = this
      override def resample(resampleTarget: ResampleTarget, method: ResampleMethod, strategy: OverviewStrategy): RasterSource = this
      override def convert(targetCellType: TargetCellType): RasterSource = inMemoryRasterSource(tile.convert(targetCellType.cellType).toArrayTile())
    }
  }

  @Test
  def testFractionalOffsetConvertsToFloat(): Unit = {
    val file = Thread.currentThread().getContextClassLoader.getResource("org/openeo/geotrellis/S2-bands.tiff")
    val originalRasterSource = GeoTiffRasterSource(file.toString)

    val originalValue = getCornerPixelValue(originalRasterSource)
    val offsetRasterSource = new ValueOffsetRasterSource(originalRasterSource, 1.0, 0.5)
    val offsetValue = getCornerPixelValueDouble(offsetRasterSource)

    assertEquals(FloatConstantNoDataCellType, offsetRasterSource.cellType)
    assertEquals(originalValue + 0.5, offsetValue, 1e-4)
  }

  @Test
  def testUByteUserDefinedNoDataWithNegativeOffset(): Unit = {
    // Matches MODIS MOD11A1/MOD21A2 view angle bands: uint8, valid 0..130, nodata 255, offset -65 -> -65..+65
    val ct = UByteUserDefinedNoDataCellType(255.toByte)
    val rawTile = UByteArrayTile(Array[Byte](0, 64, 128.toByte, 130.toByte, 255.toByte), 5, 1, ct)
    val rs = new ValueOffsetRasterSource(inMemoryRasterSource(rawTile), 1.0, -65.0)

    assertEquals(ShortConstantNoDataCellType, rs.cellType)
    val out = rs.read().get.tile.band(0)
    assertEquals(-65, out.get(0, 0))
    assertEquals(-1, out.get(1, 0)) // must NOT collide with nodata
    assertEquals(63, out.get(2, 0)) // raw 128 must NOT overflow signed byte
    assertEquals(65, out.get(3, 0)) // raw 130 must NOT overflow signed byte
    assertTrue(isNoData(out.get(4, 0)), "Raw nodata 255 must remain nodata")
  }

  @Test
  def testUShortUserDefinedNoDataWithNegativeOffset(): Unit = {
    val ct = UShortUserDefinedNoDataCellType(65535.toShort)
    val rawTile = UShortArrayTile(Array[Short](0, 64, 40000.toShort, 65535.toShort), 4, 1, ct)
    val rs = new ValueOffsetRasterSource(inMemoryRasterSource(rawTile), 1.0, -65.0)

    assertEquals(IntConstantNoDataCellType, rs.cellType)
    val out = rs.read().get.tile.band(0)
    assertEquals(-65, out.get(0, 0))
    assertEquals(-1, out.get(1, 0))
    assertEquals(39935, out.get(2, 0))
    assertTrue(isNoData(out.get(3, 0)), "Raw nodata 65535 must remain nodata")
  }

  @Test
  def testScaleAndOffsetPreservesUserDefinedNoDataAsNaN(): Unit = {
    // Matches MODIS MOD11A1 emissivity bands: uint8, nodata 0, scale 0.002, offset 0.49
    val ct = UByteUserDefinedNoDataCellType(0.toByte)
    val rawTile = UByteArrayTile(Array[Byte](0, 1, 240.toByte, 255.toByte), 4, 1, ct)
    val rs = new ValueOffsetRasterSource(inMemoryRasterSource(rawTile), 0.002, 0.49)

    assertEquals(FloatConstantNoDataCellType, rs.cellType)
    val out = rs.read().get.tile.band(0)
    assertTrue(out.getDouble(0, 0).isNaN, "Raw nodata 0 must become NaN, not 0.49")
    assertEquals(0.492, out.getDouble(1, 0), 1e-5)
    assertEquals(0.97, out.getDouble(2, 0), 1e-5)
    assertEquals(1.0, out.getDouble(3, 0), 1e-5)
  }
}
