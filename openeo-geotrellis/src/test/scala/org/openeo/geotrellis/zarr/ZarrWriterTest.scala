package org.openeo.geotrellis.zarr

import better.files.File.apply
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.luben.zstd.Zstd
import dev.zarr.zarrjava.v3.{Array => ZArray}
import geotrellis.layer.SpaceTimeKey
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.{BitArrayTile, ByteArrayTile, DoubleArrayTile, FloatArrayTile, FloatConstantNoDataCellType, IntArrayTile, IntUserDefinedNoDataCellType, MultibandTile, NoNoData, ShortArrayTile, Tile, TileLayout, UByteArrayTile, UShortArrayTile}
import geotrellis.spark._
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.vector.Extent
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertFalse, assertNull, assertTrue}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.openeo.geotrellis.{LayerFixtures, PixelType, zarr}
import org.slf4j.{Logger, LoggerFactory}

import java.nio.file.{Files, Path, Paths}
import java.nio.{ByteBuffer, ByteOrder}
import java.time.ZonedDateTime
import java.util
import scala.jdk.CollectionConverters._

object ZarrWriterTest{
  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[ZarrWriterTest])

  var sc: SparkContext = _

  @BeforeAll
  def setupSpark(): Unit = {
    sc = {
      val conf = new SparkConf().setMaster("local[8]").setAppName(getClass.getSimpleName)
        .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .set("spark.kryo.registrator", classOf[geotrellis.spark.store.kryo.KryoRegistrator].getName)
        .set("spark.ui.enabled", "true")
      SparkContext.getOrCreate(conf)
    }
    if (sc.uiWebUrl.isDefined) logger.info("Spark uiWebUrl: " + sc.uiWebUrl.get)
  }

  @AfterAll
  def tearDownSpark(): Unit = sc.stop()
}

class ZarrWriterTest {
  private val mapper = new ObjectMapper()
  private type JMap = util.Map[String, Object]

  private def readJson(path: Path): JMap = {
    assertTrue(Files.exists(path), s"$path missing")
    mapper.readValue(path.toFile, classOf[util.Map[String, Object]])
  }

  private def readNode(root: String, relPath: String): JMap =
    readJson(Paths.get(root, relPath, "zarr.json"))

  private def map(m: JMap, key: String): JMap = m.get(key).asInstanceOf[JMap]

  private def readChunk(root: String, relPath: String, index: Int*): Array[Byte] = {
    val chunkPath = index.foldLeft(Paths.get(root, relPath, "c"))((p, i) => p.resolve(i.toString))
    assertTrue(Files.exists(chunkPath), s"$chunkPath missing")
    val compressed = Files.readAllBytes(chunkPath)
    Zstd.decompress(compressed, Zstd.getFrameContentSize(compressed).toInt)
  }

  /** Chunks that only contain the fill value are not written, so a chunk may legitimately be absent. */
  private def readChunkIfPresent(root: String, relPath: String, index: Int*): Option[Array[Byte]] = {
    val chunkPath = index.foldLeft(Paths.get(root, relPath, "c"))((p, i) => p.resolve(i.toString))
    if (Files.exists(chunkPath)) Some(readChunk(root, relPath, index: _*)) else None
  }

  /** Reads the full array back with zarr-java and compares it cell by cell with the expected raster. */
  private def assertRoundTrip(root: String, relPath: String, expected: Tile): Unit = {
    val data = ZArray.open(Paths.get(root, relPath)).read()
    // element-wise getDouble respects unsigned types (get1DJavaArray(DOUBLE) does not)
    val actual = Array.tabulate(data.getSize.toInt)(i => data.getDouble(i))
    assertArrayEquals(expected.withNoData(None).toArrayDouble(), actual, 0.0, s"$relPath content differs")
  }

  private def assertGroup(node: JMap): Unit = {
    assertEquals(3, node.get("zarr_format"))
    assertEquals("group", node.get("node_type"))
  }

  /** Checks the generic Zarr v3 array metadata and returns it. */
  private def assertArray(node: JMap, shape: util.List[Integer], chunks: util.List[Integer], dims: util.List[String],
                          fillValue: Any): JMap = {
    assertEquals(3, node.get("zarr_format"))
    assertEquals("array", node.get("node_type"))
    assertEquals(shape, node.get("shape"))
    assertEquals("regular", map(node, "chunk_grid").get("name"))
    assertEquals(chunks, map(map(node, "chunk_grid"), "configuration").get("chunk_shape"))
    assertEquals("default", map(node, "chunk_key_encoding").get("name"))
    assertEquals("/", map(map(node, "chunk_key_encoding"), "configuration").get("separator"))
    // Jackson may read a number back as Integer, Long or Double, so numbers are compared by value
    (fillValue, node.get("fill_value")) match {
      case (expected: Number, actual: Number) => assertEquals(expected.doubleValue(), actual.doubleValue(), "fill_value")
      case (expected, actual) => assertEquals(expected, actual, "fill_value")
    }
    assertEquals(dims, node.get("dimension_names"))
    val codecs = node.get("codecs").asInstanceOf[util.List[JMap]]
    assertEquals(2, codecs.size())
    assertEquals("bytes", codecs.get(0).get("name"))
    val bytesConfig = map(codecs.get(0), "configuration")
    if (bytesConfig != null) assertEquals("little", bytesConfig.get("endian"))
    assertEquals("zstd", codecs.get(1).get("name"))
    assertEquals(3, map(codecs.get(1), "configuration").get("level"))
    assertFalse(map(node, "attributes").containsKey("_ARRAY_DIMENSIONS"))
    node
  }

  private def assertDataAttributes(node: JMap, crsCode: String, expectedShape: util.List[Integer], expectedBbox: Extent, temporal: Boolean): Unit = {
    val attr = map(node, "attributes")
    val crs = map(attr, "_CRS")
    assertTrue(crs.containsKey("wkt"))
    assertEquals(crsCode, crs.get("code"))
    assertEquals(expectedShape, crs.get("proj:shape"))
    assertBboxEquals(expectedBbox, crs.get("proj:bbox"))
    val extent = map(attr, "extent")
    assertTrue(extent.containsKey("spatial"))
    assertEquals(temporal, extent.containsKey("temporal"))
  }

  private def assertNoV2Files(root: String): Unit = {
    val stream = Files.walk(Paths.get(root))
    try {
      stream.iterator().asScala.foreach { p =>
        val name = p.getFileName.toString
        assertFalse(Set(".zarray", ".zattrs", ".zgroup", ".zmetadata").contains(name), s"Unexpected V2 file $p")
      }
    } finally stream.close()
  }

  private def assertConsolidated(root: String, expectedKeys: Set[String]): Unit = {
    val rootNode = readNode(root, "")
    assertGroup(rootNode)
    val consolidated = map(rootNode, "consolidated_metadata")
    assertEquals("inline", consolidated.get("kind"))
    assertEquals(false, consolidated.get("must_understand"))
    val metadata = map(consolidated, "metadata")
    assertEquals(expectedKeys, metadata.keySet().asScala.toSet)
    expectedKeys.foreach { k => assertEquals(readNode(root, k), metadata.get(k)) }
  }

  private def assertXY(root: String, rows: Int, cols: Int): Unit = {
    val x = assertArray(readNode(root, "x"), util.Arrays.asList(cols), util.Arrays.asList(cols), util.Arrays.asList("x"), "NaN")
    assertEquals("float64", x.get("data_type"))
    assertEquals(cols * 8, readChunk(root, "x", 0).length)
    val y = assertArray(readNode(root, "y"), util.Arrays.asList(rows), util.Arrays.asList(rows), util.Arrays.asList("y"), "NaN")
    assertEquals("float64", y.get("data_type"))
    assertEquals(rows * 8, readChunk(root, "y", 0).length)
  }

  private def bytesPerValue(dataType: String): Int = dataType match {
    case "int8" | "uint8" => 1
    case "int16" | "uint16" => 2
    case "int32" | "float32" => 4
    case "int64" | "float64" => 8
  }

  @Test
  def testWriteSingleBandRDD(@TempDir tempDir: Path): Unit ={
    val layoutCols = 8
    val layoutRows = 4

    def testInput(multibandTile: MultibandTile, filePrefix:String, expectedType: String, expectedFill: Any): Unit = {
      val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, multibandTile, TileLayout(layoutCols, layoutRows, 256, 256), LatLng)
      val filename = (tempDir / (filePrefix+".zarr")).toString()
      zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD, filename, new ZarrOptions)

      val node = assertArray(readNode(filename, filePrefix), util.Arrays.asList(1024, 2048), util.Arrays.asList(256, 256), util.Arrays.asList("y", "x"), expectedFill)
      assertEquals(expectedType, node.get("data_type"))
      // _FillValue is only written when the cell type defines no-data, and then equals fill_value
      if (multibandTile.cellType.isInstanceOf[NoNoData])
        assertFalse(map(node, "attributes").containsKey("_FillValue"))
      else
        assertEquals(node.get("fill_value"), map(node, "attributes").get("_FillValue"))
      val m = tileLayerRDD.metadata
      assertDataAttributes(node, "EPSG:4326", util.Arrays.asList(1024, 2048),
        m.extent, temporal = false)
      assertXY(filename, 1024, 2048)
      for (row <- 0 until layoutRows; col <- 0 until layoutCols) {
        readChunkIfPresent(filename, filePrefix, row, col).foreach(c => assertEquals(256 * 256 * bytesPerValue(expectedType), c.length))
      }
      assertRoundTrip(filename, filePrefix, multibandTile.band(0))
      assertConsolidated(filename, Set(filePrefix, "x", "y"))
      assertNoV2Files(filename)
    }
    val intImage = LayerFixtures.createTextImage( layoutCols*256, layoutRows*256)
    val imageTile = BitArrayTile(Array.concat(Array.fill[Byte](layoutCols*layoutRows*4096){0},Array.fill[Byte](layoutCols*layoutRows*4096){1}),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile),"bitOut", "uint8", 0)
    testInput(MultibandTile(ByteArrayTile(intImage,layoutCols*256, layoutRows*256)),"byteOut", "int8", Byte.MinValue)
    testInput(MultibandTile(UByteArrayTile(intImage,layoutCols*256, layoutRows*256)),"uByteOut", "uint8", 0)
    testInput(MultibandTile(FloatArrayTile(intImage.map(_.toFloat),layoutCols*256, layoutRows*256)),"floatOut", "float32", "NaN")
    testInput(MultibandTile(ShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)),"shortOut", "int16", Short.MinValue)
    testInput(MultibandTile(UShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)),"uShortOut", "uint16", 0)
    testInput(MultibandTile(DoubleArrayTile(intImage.map(_.toDouble),layoutCols*256, layoutRows*256)),"doubleOut", "float64", "NaN")
    testInput(MultibandTile(IntArrayTile(intImage.map(_.toInt),layoutCols*256, layoutRows*256)),"intOut", "int32", Int.MinValue)
  }

  @Test
  def testWriteMultiBandRDD(@TempDir tempDir: Path): Unit ={
    val layoutCols = 8
    val layoutRows = 4

    def testInput(tile: Tile, filePrefix:String, expectedFill: Any): Unit = {
      val secondBand = tile.map { x => if (x >= 5) 10 else 100 }
      val thirdBand = tile.map { x => if (x >= 5) 50 else 200 }
      val zarrOptions = new ZarrOptions
      zarrOptions.setBands(3, new java.util.ArrayList(java.util.Arrays.asList("B01", "B02", "B04")))

      val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile, secondBand, thirdBand), TileLayout(layoutCols, layoutRows, 256, 256), LatLng)
      val filename = (tempDir / (filePrefix+".zarr")).toString()
      zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD.withContext {
        _.repartition(layoutCols * layoutRows)
      }, filename, zarrOptions)

      val m = tileLayerRDD.metadata
      for (band <- Seq("B01", "B02", "B04")) {
        val node = assertArray(readNode(filename, band), util.Arrays.asList(1024, 2048), util.Arrays.asList(256, 256), util.Arrays.asList("y", "x"), expectedFill)
        assertDataAttributes(node, "EPSG:4326", util.Arrays.asList(1024, 2048), m.extent, temporal = false)
        val size = bytesPerValue(node.get("data_type").toString)
        for (row <- 0 until layoutRows; col <- 0 until layoutCols) {
          readChunkIfPresent(filename, band, row, col).foreach(c => assertEquals(256 * 256 * size, c.length))
        }
      }
      Seq("B01" -> tile, "B02" -> secondBand, "B04" -> thirdBand).foreach { case (band, expected) =>
        assertRoundTrip(filename, band, expected)
      }
      assertXY(filename, 1024, 2048)
      assertConsolidated(filename, Set("B01", "B02", "B04", "x", "y"))
      assertNoV2Files(filename)
    }
    val intImage = LayerFixtures.createTextImage( layoutCols*256, layoutRows*256)
    val imageTile = BitArrayTile(Array.concat(Array.fill[Byte](layoutCols*layoutRows*4096){0},Array.fill[Byte](layoutCols*layoutRows*4096){1}),layoutCols*256, layoutRows*256)
    testInput(imageTile,"bitOut", 0)
    testInput(ByteArrayTile(intImage,layoutCols*256, layoutRows*256),"byteOut", Byte.MinValue)
    testInput(UByteArrayTile(intImage,layoutCols*256, layoutRows*256),"uByteOut", 0)
    testInput(FloatArrayTile(intImage.map(_.toFloat),layoutCols*256, layoutRows*256),"floutOut", "NaN")
    testInput(ShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256),"shortOut", Short.MinValue)
    testInput(UShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256),"uShortOut", 0)
    testInput(DoubleArrayTile(intImage.map(_.toDouble),layoutCols*256, layoutRows*256),"doubleOut", "NaN")
    testInput(IntArrayTile(intImage.map(_.toInt),layoutCols*256, layoutRows*256),"intOut", Int.MinValue)
  }

  @Test
  def testFillValue(@TempDir tempDir: Path): Unit = {
    val tile = IntArrayTile.fill(1, 512, 512).convert(IntUserDefinedNoDataCellType(-1))
    val rdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile), TileLayout(2, 2, 256, 256), LatLng)
    val filename = (tempDir / "nodata.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, filename, new ZarrOptions)
    val node = readNode(filename, "nodata")
    assertEquals(-1, node.get("fill_value"))
    assertEquals(-1, map(node, "attributes").get("_FillValue"))
  }

  @Test
  def testWriteFloat32ZeroToOne(@TempDir tempDir: Path): Unit = {
    val layoutCols = 2
    val layoutRows = 1
    val tileSize = 32
    val cols = layoutCols * tileSize
    val rows = layoutRows * tileSize

    val rand = new scala.util.Random(42)
    val values: Array[Float] = Array.fill(cols * rows)(rand.nextFloat())
    assertTrue(values.forall(v => v >= 0f && v < 1f))

    val tile = FloatArrayTile(values, cols, rows)
    assertEquals(FloatConstantNoDataCellType, tile.cellType)

    val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile), TileLayout(layoutCols, layoutRows, tileSize, tileSize), LatLng)
    assertEquals(FloatConstantNoDataCellType, tileLayerRDD.metadata.cellType)

    val filePrefix = "float01Out"
    val filename = (tempDir / (filePrefix + ".zarr")).toString()
    zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD, filename, new ZarrOptions)

    val node = readNode(filename, filePrefix)
    assertEquals("float32", node.get("data_type"))
    assertEquals(util.Arrays.asList(rows, cols), node.get("shape"))
    assertEquals(util.Arrays.asList(tileSize, tileSize), map(map(node, "chunk_grid"), "configuration").get("chunk_shape"))

    val zarrArray = ZArray.open(Paths.get(filename, filePrefix))
    assertArrayEquals(Array(rows.toLong, cols.toLong), zarrArray.metadata().shape)
    val readValues = zarrArray.read().get1DJavaArray(ucar.ma2.DataType.FLOAT).asInstanceOf[Array[Float]]
    assertEquals(values.length, readValues.length)
    assertTrue(readValues.forall(v => v >= 0f && v < 1f), "zarr-java: values outside [0, 1)")
    assertArrayEquals(values, readValues, 1e-6f)
  }

  @Test
  def testWriteSpaceTime(@TempDir tempDir:Path):Unit ={
    val date1 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val extentTAP3857 = Extent(564389 - 10, 6659413 - 10, 565503 + 10, 6660301 + 10)

    // randomNoiseLayer sets no-data to 32767, cast to the cell type (Bit has no no-data)
    val expectedFill: Map[PixelType, Any] = Map(PixelType.Bit -> 0, PixelType.Byte -> 32767.toByte,
      PixelType.Int -> 32767, PixelType.Float -> 32767.0, PixelType.Short -> 32767, PixelType.Double -> 32767.0)
    for{pixeltype <- List(PixelType.Bit,PixelType.Byte,PixelType.Int,PixelType.Float,PixelType.Short,PixelType.Double)} {
      for {
        date2 <- List(date1.plusDays(2), date1.plusHours(2))
      } {
        val dates = List(date1, date2)
        val dataCubeContextRDD: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(
          pixelType = pixeltype,
          extent = extentTAP3857,
          crs = CRS.fromName("EPSG:3857"),
          dates = Some(dates)
        )
        val prefix = pixeltype.toString + "out"
        val filename = (tempDir / (prefix + ".zarr")).toString()
        zarr.ZarrWriter.saveZarr(dataCubeContextRDD, filename, new ZarrOptions)

        val tileRows = dataCubeContextRDD.metadata.tileRows
        val tileCols = dataCubeContextRDD.metadata.tileCols
        val node = assertArray(readNode(filename, prefix), util.Arrays.asList(2, 256, 256), util.Arrays.asList(1, tileRows, tileCols),
          util.Arrays.asList("time", "y", "x"), expectedFill(pixeltype))
        assertDataAttributes(node, "EPSG:3857", util.Arrays.asList(256, 256),
          extentTAP3857, temporal = true)

        val time = assertArray(readNode(filename, "time"), util.Arrays.asList(2), util.Arrays.asList(2), util.Arrays.asList("time"), 0)
        assertEquals("int64", time.get("data_type"))
        assertEquals("milliseconds since 1970-01-01T00:00:00Z", map(time, "attributes").get("units"))
        if (map(node, "attributes").containsKey("_FillValue")) {
          assertEquals(node.get("fill_value"), map(node, "attributes").get("_FillValue"))
        }
        val timeBuf = ByteBuffer.wrap(readChunk(filename, "time", 0)).order(ByteOrder.LITTLE_ENDIAN)
        assertEquals(date1.toInstant.toEpochMilli, timeBuf.getLong)
        assertEquals(date2.toInstant.toEpochMilli, timeBuf.getLong)

        val size = bytesPerValue(node.get("data_type").toString)
        val timeIndex = Map(date1.toInstant.toEpochMilli -> 0, date2.toInstant.toEpochMilli -> 1)
        for (key <- dataCubeContextRDD.keys.collect()) {
          readChunkIfPresent(filename, prefix, timeIndex(key.instant), key.row, key.col)
            .foreach(chunk => assertEquals(tileRows * tileCols * size, chunk.length))
        }
        assertXY(filename, 256, 256)
        assertConsolidated(filename, Set(prefix, "x", "y", "time"))
        assertNoV2Files(filename)
      }
    }
  }

  @Test
  def testCropBoundsLabelsMatchData(@TempDir tempDir: Path): Unit = {
    val cols = 4 * 256
    val rows = 2 * 256
    val values = (0 until cols * rows).toArray
    val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(IntArrayTile(values, cols, rows)), TileLayout(4, 2, 256, 256), LatLng)
    val md = tileLayerRDD.metadata
    val (cw, ch) = (md.cellwidth, md.cellheight)
    // crop that does not start on a tile boundary
    val (colOff, rowOff, width, height) = (7, 9, 300, 200)
    val crop = Extent(md.extent.xmin + colOff * cw, md.extent.ymax - (rowOff + height) * ch, md.extent.xmin + (colOff + width) * cw, md.extent.ymax - rowOff * ch)

    val options = new ZarrOptions
    options.setCropBounds(crop)
    val filename = (tempDir / "cropOut.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD, filename, options)

    val data = ZArray.open(Paths.get(filename, "cropOut"))
    assertArrayEquals(Array(height.toLong, width.toLong), data.metadata().shape)
    val x = ZArray.open(Paths.get(filename, "x")).read().get1DJavaArray(ucar.ma2.DataType.DOUBLE).asInstanceOf[Array[Double]]
    val y = ZArray.open(Paths.get(filename, "y")).read().get1DJavaArray(ucar.ma2.DataType.DOUBLE).asInstanceOf[Array[Double]]
    assertEquals(width, x.length)
    assertEquals(height, y.length)
    assertEquals(crop.xmin + cw / 2, x.head, cw * 1e-6)
    assertEquals(crop.ymax - ch / 2, y.head, ch * 1e-6)

    val pixels = data.read().get1DJavaArray(ucar.ma2.DataType.INT).asInstanceOf[Array[Int]]
    assertEquals(values(rowOff * cols + colOff), pixels(0))
    assertEquals(values((rowOff + height - 1) * cols + colOff + width - 1), pixels(pixels.length - 1))

    val crs = map(map(readNode(filename, "cropOut"), "attributes"), "_CRS")
    assertEquals(util.Arrays.asList(height, width), crs.get("proj:shape"))
    assertBboxEquals(crop, crs.get("proj:bbox"))
  }

  private def assertBboxEquals(expected: Extent, actual: Any): Unit = {
    val actualValues = actual.asInstanceOf[java.util.List[Double]].toArray.map(_.asInstanceOf[Double])
    assertEquals(4, actualValues.length)
    Seq(expected.xmin, expected.ymin, expected.xmax, expected.ymax).zip(actualValues).foreach { case (e, a) => assertEquals(e, a, 1e-9) }
  }

  @Test
  def testTimeIsSorted(@TempDir tempDir: Path): Unit = {
    val date1 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val dates = List(date1.plusDays(5), date1, date1.plusDays(3))
    val rdd = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564389, 6659413, 565503, 6660301), CRS.fromName("EPSG:3857"), dates = Some(dates))
    val filename = (tempDir / "sortedOut.zarr").toString()
    zarr.ZarrWriter.saveZarr(rdd, filename, new ZarrOptions)

    val time = ZArray.open(Paths.get(filename, "time")).read().get1DJavaArray(ucar.ma2.DataType.LONG).asInstanceOf[Array[Long]]
    assertEquals(3, time.length)
    assertEquals(time.sorted.toSeq, time.toSeq)
  }
  @Test
  def testReturnsItem(@TempDir tempDir: Path): Unit = {
    val date1 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val dates = List(date1, date1.plusDays(3))
    val rdd = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564389, 6659413, 565503, 6660301), CRS.fromName("EPSG:3857"), dates = Some(dates))
    val filename = (tempDir / "itemOut.zarr").toString()
    val item = zarr.ZarrWriter.saveZarr(rdd, filename, new ZarrOptions)

    val stac = item.toStacMap
    val properties = stac.get("properties").asInstanceOf[java.util.Map[String, Any]]
    assertNull(properties.get("datetime"))
    assertTrue(properties.get("start_datetime").toString.startsWith("1990-01-02"))
    assertTrue(properties.get("end_datetime").toString.startsWith("1990-01-05"))
    assertTrue(stac.containsKey("bbox"))
    assertTrue(stac.containsKey("geometry"))
    assertEquals(java.util.Collections.singleton("openEO"), item.assets.keySet)
    assertEquals(filename, item.assets.values.iterator.next.href)
    assertEquals("application/vnd+zarr", item.assets.values.iterator.next.mediaType)
  }
}
