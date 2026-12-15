package org.openeo.geotrellis.zarr

import better.files.File.apply
import com.fasterxml.jackson.databind.ObjectMapper
import com.github.luben.zstd.Zstd
import dev.zarr.zarrjava.v3.{Array => ZArray}
import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.{CellSize, BitArrayTile, ByteArrayTile, DoubleArrayTile, FloatArrayTile, FloatConstantNoDataCellType, IntArrayTile, IntUserDefinedNoDataCellType, MultibandTile, NoNoData, ShortArrayTile, Tile, TileLayout, UByteArrayTile, UShortArrayTile}
import geotrellis.spark._
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.vector.{Extent, ProjectedExtent}
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertFalse, assertNull, assertThrows, assertTrue}
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.openeo.geotrellis.file.{FixedFeaturesOpenSearchClient, PyramidFactory}
import org.openeo.geotrellis.sharding.{ShardInfo, ShardPlan, ShardPlanner}
import org.openeo.geotrellis.{LayerFixtures, PixelType, ProjectedPolygons, zarr}
import org.openeo.geotrelliscommon.{DataCubeParameters, SparseSpaceTimePartitioner}
import org.openeo.opensearch.OpenSearchResponses
import org.slf4j.{Logger, LoggerFactory}
import software.amazon.awssdk.core.ResponseInputStream
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.http.AbortableInputStream
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model._

import java.io.ByteArrayInputStream
import java.nio.file.{Files, Path, Paths}
import java.nio.{ByteBuffer, ByteOrder}
import java.time.ZonedDateTime
import java.util
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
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

  private def shardOf(full: MultibandTileLayerRDD[SpaceTimeKey], plan: ShardPlan, shard: ShardInfo, shardLocalLayout: Boolean): MultibandTileLayerRDD[SpaceTimeKey] = {
    val bounds = shard.tileBounds
    val layout = full.metadata.layout
    val tileWidth = plan.tileCols * full.metadata.cellwidth
    val tileHeight = plan.tileRows * full.metadata.cellheight
    // position of the first tile of the layout in the chunk grid of the output
    val colOffset = math.rint((layout.extent.xmin - plan.outputExtent.xmin) / tileWidth).toInt
    val rowOffset = math.rint((plan.outputExtent.ymax - layout.extent.ymax) / tileHeight).toInt
    if (!shardLocalLayout) {
      // a layer that was loaded with a bounding box around the shard, so it can have more tiles than the shard
      val nearShard = full.filter { case (k, _) =>
        bounds.buffer(1).contains(k.col + colOffset, k.row + rowOffset)
      }
      ContextRDD(nearShard, full.metadata.copy(extent = shard.extent))
    } else {
      // like a layer that was loaded for the shard only: its layout starts at the shard
      val layoutExtent = Extent(
        plan.outputExtent.xmin + bounds.colMin * tileWidth,
        plan.outputExtent.ymax - (bounds.rowMax + 1) * tileHeight,
        plan.outputExtent.xmin + (bounds.colMax + 1) * tileWidth,
        plan.outputExtent.ymax - bounds.rowMin * tileHeight)
      val shardLayout = LayoutDefinition(layoutExtent, TileLayout(bounds.width, bounds.height, plan.tileCols, plan.tileRows))
      val shifted = full
        .filter { case (k, _) => bounds.contains(k.col + colOffset, k.row + rowOffset) }
        .map { case (k, v) => (SpaceTimeKey(k.col + colOffset - bounds.colMin, k.row + rowOffset - bounds.rowMin, k.instant), v) }
      val keyBounds = full.metadata.bounds.get
      ContextRDD(shifted, full.metadata.copy(
        layout = shardLayout,
        extent = shard.extent,
        bounds = KeyBounds(SpaceTimeKey(0, 0, keyBounds.minKey.instant), SpaceTimeKey(bounds.width - 1, bounds.height - 1, keyBounds.maxKey.instant))))
    }
  }

  private def relativeFiles(root: Path): Seq[String] = {
    val stream = Files.walk(root)
    try stream.iterator().asScala.filter(Files.isRegularFile(_)).map(p => root.relativize(p).toString).toSeq.sorted
    finally stream.close()
  }

  /** The files of both stores are the same: the metadata by content, the chunks byte for byte. */
  private def assertSameStore(singlePath: Path, shardedPath: Path): Unit = {
    assertEquals(relativeFiles(singlePath), relativeFiles(shardedPath))
    for (file <- relativeFiles(singlePath)) {
      if (file.endsWith("zarr.json")) {
        assertEquals(readJson(singlePath.resolve(file)), readJson(shardedPath.resolve(file)), s"$file differs")
      } else {
        assertArrayEquals(Files.readAllBytes(singlePath.resolve(file)), Files.readAllBytes(shardedPath.resolve(file)), s"$file differs")
      }
    }
  }

  private def writeSharded(full: MultibandTileLayerRDD[SpaceTimeKey], path: String, plan: ShardPlan, shardLocalLayout: Boolean, options: () => ZarrOptions = () => new ZarrOptions): Seq[ZarrShardResult] = {
    var leader: Option[ZarrShardResult] = None
    val results = plan.shards.asScala.map { shard =>
      val zarrOptions = options()
      zarrOptions.setShard(plan, shard)
      leader.foreach(zarrOptions.setReference)
      val result = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout), path, zarrOptions)
      if (leader.isEmpty && result.initialisedOutput) leader = Some(result)
      result
    }.toSeq
    zarr.ZarrWriter.finalizeZarr(path, leader.get)
    results
  }

  @Test
  def testShardedWriteIsEqualToSingleWrite(@TempDir tempDir: Path): Unit = {
    val dates = List(ZonedDateTime.parse("1990-01-02T00:00:00Z"), ZonedDateTime.parse("1990-01-04T00:00:00Z"), ZonedDateTime.parse("1990-01-09T00:00:00Z"))
    // 4x4 chunks of 64 pixels of 2 meter
    val extent = Extent(564388, 6659412, 564388 + 512, 6659412 + 512)
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, extent, CRS.fromName("EPSG:3857"), dates = Some(dates))
    // the crop starts at a chunk boundary
    val crop = Extent(564388 + 128, 6659412, 564388 + 512, 6659412 + 512 - 128)

    for ((shardSize, shardLocalLayout, cropBounds, expectedChunks) <- Seq(
      (128, false, null, 16), (128, true, null, 16), (64, true, null, 16), (256, false, null, 16), (128, true, crop, 9), (64, false, crop, 9))) {
      val name = s"sharded_${shardSize}_${shardLocalLayout}_${cropBounds != null}"
      val singleFile = Files.createDirectories(tempDir.resolve(s"single_$name")).resolve(s"$name.zarr").toString
      val singleOptions = new ZarrOptions
      singleOptions.setCropBounds(cropBounds)
      zarr.ZarrWriter.saveZarr(full, singleFile, singleOptions)

      val shardedFile = (tempDir / s"$name.zarr").toString()
      val plan = ShardPlanner.planShards(full.metadata, cropBounds, shardSize)
      assertTrue(plan.aligned)
      val cachedBefore = ZarrWriterTest.sc.getPersistentRDDs.keySet
      val results = writeSharded(full, shardedFile, plan, shardLocalLayout)
      assertEquals(1, results.count(_.initialisedOutput))
      assertEquals(expectedChunks * dates.size, results.map(_.tilesWritten).sum)
      assertTrue(ZarrWriterTest.sc.getPersistentRDDs.keySet.subsetOf(cachedBefore), "shards must not leave cached RDDs behind")

      assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
      assertNoV2Files(shardedFile)
      assertRoundTripEquals(singleFile, shardedFile, name)
    }
  }

  /** Reads both arrays back with zarr-java, so the chunk files are decoded the way a reader does. */
  private def assertRoundTripEquals(singleFile: String, shardedFile: String, name: String): Unit = {
    val single = ZArray.open(Paths.get(singleFile, name))
    val sharded = ZArray.open(Paths.get(shardedFile, name))
    assertArrayEquals(single.metadata().shape, sharded.metadata().shape)
    assertArrayEquals(single.read().get1DJavaArray(ucar.ma2.DataType.FLOAT).asInstanceOf[Array[Float]],
      sharded.read().get1DJavaArray(ucar.ma2.DataType.FLOAT).asInstanceOf[Array[Float]], 0f)
  }

  @Test
  def testShardedWriteMultipleBandsAndSpatial(@TempDir tempDir: Path): Unit = {
    val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(
      ZarrWriterTest.sc,
      MultibandTile(
        FloatArrayTile(Array.tabulate(256 * 128)(_.toFloat), 256, 128),
        FloatArrayTile(Array.tabulate(256 * 128)(i => -i.toFloat), 256, 128)),
      TileLayout(4, 2, 64, 64), LatLng)
    def zarrOptions(): ZarrOptions = {
      val options = new ZarrOptions
      options.setBands(2, new java.util.ArrayList(java.util.Arrays.asList("B01", "B02")))
      options
    }

    val singleFile = Files.createDirectories(tempDir.resolve("single")).resolve("out.zarr").toString
    zarr.ZarrWriter.saveZarrSpatial(tileLayerRDD, singleFile, zarrOptions())

    val shardedFile = Files.createDirectories(tempDir.resolve("sharded")).resolve("out.zarr").toString
    val plan = ShardPlanner.planShards(tileLayerRDD.metadata, null, 128)
    assertEquals(2, plan.shardCount)
    var leader: Option[ZarrShardResult] = None
    for (shard <- plan.shards.asScala) {
      val options = zarrOptions()
      options.setShard(plan, shard)
      leader.foreach(options.setReference)
      val bounds = shard.tileBounds
      val inShard = tileLayerRDD.filter { case (k, _) => bounds.contains(k.col, k.row) }
      val result = zarr.ZarrWriter.saveZarrShardSpatial(ContextRDD(inShard, tileLayerRDD.metadata), shardedFile, options)
      assertEquals(4L, result.tilesWritten)
      if (leader.isEmpty) leader = Some(result)
    }
    zarr.ZarrWriter.finalizeZarr(shardedFile, leader.get)

    assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
    assertConsolidated(shardedFile, Set("B01", "B02", "x", "y"))
  }

  @Test
  def testEmptyShardDoesNotInitialise(@TempDir tempDir: Path): Unit = {
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564389, 6659413, 565503, 6660301), CRS.fromName("EPSG:3857"), dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"))))
    val plan = ShardPlanner.planShards(full.metadata, null, 128)
    val filename = (tempDir / "empty.zarr").toString()
    val options = new ZarrOptions
    options.setShard(plan, plan.shards.get(0))
    val none = ContextRDD(full.filter(_ => false), full.metadata)
    val result = zarr.ZarrWriter.saveZarrShard(none, filename, options)
    assertTrue(result.isEmpty)
    assertFalse(result.initialisedOutput)
    assertFalse(Files.exists(Paths.get(filename)))
  }

  @Test
  def testShardsAreValidatedAgainstTheInitialisingShard(@TempDir tempDir: Path): Unit = {
    val dates = List(ZonedDateTime.parse("1990-01-02T00:00:00Z"), ZonedDateTime.parse("1990-01-04T00:00:00Z"))
    val extent = Extent(564389, 6659413, 564389 + 256, 6659413 + 256)
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, extent, CRS.fromName("EPSG:3857"), dates = Some(dates))
    val plan = ShardPlanner.planShards(full.metadata, null, 128)
    val filename = (tempDir / "validated.zarr").toString()

    val first = new ZarrOptions
    first.setShard(plan, plan.shards.get(0))
    val leader = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, plan.shards.get(0), shardLocalLayout = false), filename, first)
    assertTrue(leader.initialisedOutput)
    assertEquals(full.metadata.cellType, leader.cellType)
    assertEquals(2, leader.timeAxis.length)

    // another data type
    val other = LayerFixtures.randomNoiseLayer(PixelType.Short, extent, CRS.fromName("EPSG:3857"), dates = Some(dates))
    val wrongType = new ZarrOptions
    wrongType.setShard(plan, plan.shards.get(1))
    wrongType.setReference(leader)
    val typeException = assertThrows(classOf[IllegalStateException], () => zarr.ZarrWriter.saveZarrShard(shardOf(other, plan, plan.shards.get(1), shardLocalLayout = false), filename, wrongType))
    assertTrue(typeException.getMessage.contains(s"initialised with ${full.metadata.cellType}"), typeException.getMessage)

    // a date that the time axis does not have
    val otherDates = LayerFixtures.randomNoiseLayer(PixelType.Float, extent, CRS.fromName("EPSG:3857"), dates = Some(List(dates.head, dates.last.plusDays(1))))
    val wrongDate = new ZarrOptions
    wrongDate.setShard(plan, plan.shards.get(1))
    wrongDate.setReference(leader)
    val exception = assertThrows(classOf[Exception], () => zarr.ZarrWriter.saveZarrShard(shardOf(otherDates, plan, plan.shards.get(1), shardLocalLayout = false), filename, wrongDate))
    assertTrue(Iterator.iterate[Throwable](exception)(_.getCause).takeWhile(_ != null).exists(_.getMessage.contains("time axis")), exception.toString)

    // a layout that is not aligned with the plan
    val shifted = ContextRDD(full.filter(_ => true), full.metadata.copy(layout = full.metadata.layout.copy(extent = full.metadata.layout.extent.translate(10.0, 0.0))))
    val misaligned = new ZarrOptions
    misaligned.setShard(plan, plan.shards.get(1))
    misaligned.setReference(leader)
    assertThrows(classOf[IllegalStateException], () => zarr.ZarrWriter.saveZarrShard(shardOf(shifted, plan, plan.shards.get(1), shardLocalLayout = false), filename, misaligned))
  }

  @Test
  def testFinalizeNeedsTheShardThatInitialisedTheOutput(@TempDir tempDir: Path): Unit = {
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564389, 6659413, 564389 + 256, 6659413 + 256), CRS.fromName("EPSG:3857"), dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"))))
    val plan = ShardPlanner.planShards(full.metadata, null, 128)
    val filename = (tempDir / "finalize.zarr").toString()
    val leaderOptions = new ZarrOptions
    leaderOptions.setShard(plan, plan.shards.get(0))
    val leader = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, plan.shards.get(0), shardLocalLayout = false), filename, leaderOptions)
    val followerOptions = new ZarrOptions
    followerOptions.setShard(plan, plan.shards.get(1))
    followerOptions.setReference(leader)
    val follower = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, plan.shards.get(1), shardLocalLayout = false), filename, followerOptions)
    assertFalse(follower.initialisedOutput)
    assertThrows(classOf[IllegalArgumentException], () => zarr.ZarrWriter.finalizeZarr(filename, follower))
    assertFalse(Files.exists(Paths.get(filename, "zarr.json")), "the store is not complete before it is finalized")
    zarr.ZarrWriter.finalizeZarr(filename, leader)
    assertConsolidated(filename, Set("finalize", "x", "y", "time"))
  }

  /**
   * Loads every shard on its own, like the driver does, instead of cutting shards out of the complete layer.
   * FileLayerProvider picks the tile size (so the chunk size) from the size of the extent: 512 pixels from
   * 2 x 256 pixels, 256 below that.
   */
  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasEodataData")
  @ParameterizedTest
  @CsvSource(Array("600,512", "1100,1024", "450,256"))
  def testShardedWriteOfFileLayerIsEqualToSingleWrite(extentPixels: Int, shardSize: Int, @TempDir tempDir: Path): Unit = {
    val openSearchClient = new FixedFeaturesOpenSearchClient
    val safe = "/eodata/Sentinel-2/MSI/L2A/2026/02/03/S2A_MSIL2A_20260203T105211_N0511_R051_T31UFS_20260203T123310.SAFE"
    val granule = "GRANULE/L2A_T31UFS_A055461_20260203T105206/IMG_DATA/R10m/T31UFS_20260203T105211"
    openSearchClient.addFeature(
      OpenSearchResponses.featureBuilder()
        .withId("S2A_MSIL2A_20260203T105211_N0511_R051_T31UFS_20260203T123310")
        .withNominalDate("2026-02-03T10:52:11.024000Z")
        .withBBox(4.408715109637645, 50.427909835442705, 6.017025008525815, 51.44235231685392)
        .addLink(href = s"$safe/${granule}_B04_10m.jp2", title = "B04", bandNames = Collections.singletonList("B04"))
        .withCRS("EPSG:32631")
        .withRasterExtent(600000, 5590200, 709800, 5700000)
        .withResolution(10)
        .build
    )
    val factory = new PyramidFactory(
      openSearchClient,
      openSearchCollectionId = "https://stac.openeo.vito.be",
      openSearchLinkTitles = Collections.singletonList("B04"),
      rootPath = null,
      maxSpatialResolution = CellSize(10, 10),
    )

    // the last chunks are partial
    val bbox = Extent(620000, 5640000, 620000 + extentPixels * 10, 5640000 + extentPixels * 10)
    def load(extent: Extent): MultibandTileLayerRDD[SpaceTimeKey] = {
      val parameters = new DataCubeParameters
      parameters.layoutScheme = "FloatingLayoutScheme"
      parameters.globalExtent = Some(ProjectedExtent(bbox, CRS.fromEpsgCode(32631)))
      parameters.setFixedLayout(true)
      parameters.tileSize = 256
      factory.datacube_seq(
        ProjectedPolygons.fromExtent(extent, "EPSG:32631"),
        "2026-02-03T00:00:00Z", "2026-02-04T00:00:00Z", Collections.emptyMap(), "", parameters
      ).head._2
    }

    val full = load(bbox)
    val name = s"file_layer_${extentPixels}_$shardSize"
    val singleFile = Files.createDirectories(tempDir.resolve("single")).resolve(s"$name.zarr").toString
    val singleOptions = new ZarrOptions
    singleOptions.setCropBounds(bbox)
    zarr.ZarrWriter.saveZarr(full, singleFile, singleOptions)

    val plan = ShardPlanner.planShards(full.metadata, bbox, shardSize)
    assertTrue(plan.aligned)
    assertEquals(32631, plan.epsg)
    assertTrue(plan.shardCount > 1, plan.toString)

    val shardedFile = Files.createDirectories(tempDir.resolve("sharded")).resolve(s"$name.zarr").toString
    var leader: Option[ZarrShardResult] = None
    for (shard <- plan.shards.asScala) {
      val options = new ZarrOptions
      options.setShard(plan, shard)
      leader.foreach(options.setReference)
      val result = zarr.ZarrWriter.saveZarrShard(load(shard.extent), shardedFile, options)
      if (leader.isEmpty && result.initialisedOutput) leader = Some(result)
    }
    zarr.ZarrWriter.finalizeZarr(shardedFile, leader.get)

    assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
  }

  /** Builds a multi-orbit-like cube where each of the 4 shards has a different subset of dates (including an empty shard). */
  private def disjointDatesCube(dates: Seq[ZonedDateTime]): (MultibandTileLayerRDD[SpaceTimeKey], ShardPlan) = {
    // 4x4 chunks of 64 pixels of 2 meter -> 2x2 shards of 128 pixels
    val extent = Extent(564388, 6659412, 564388 + 512, 6659412 + 512)
    val base = LayerFixtures.randomNoiseLayer(PixelType.Float, extent, CRS.fromName("EPSG:3857"), dates = Some(dates.toList))
    val plan = ShardPlanner.planShards(base.metadata, null, 128)
    assertEquals(4, plan.shardCount)
    val datesByShard: Map[Int, Set[Long]] = Map(
      0 -> Set(dates(0).toInstant.toEpochMilli, dates(3).toInstant.toEpochMilli),
      1 -> Set(dates(1).toInstant.toEpochMilli, dates(4).toInstant.toEpochMilli),
      2 -> Set.empty[Long], // empty shard
      3 -> Set(dates(1).toInstant.toEpochMilli, dates(2).toInstant.toEpochMilli)
    )
    val shardBounds = plan.shards.asScala.map(s => s.index -> s.tileBounds).toMap
    val filtered = base.filter { case (k, _) =>
      shardBounds.exists { case (idx, bounds) =>
        bounds.contains(k.col, k.row) && datesByShard(idx).contains(k.instant)
      }
    }
    (ContextRDD(filtered, base.metadata), plan)
  }

  @Test
  def testStagedShardedWriteAssemblesDisjointTimeAxes(@TempDir tempDir: Path): Unit = {
    val d0 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val dates = Seq(d0, d0.plusDays(1), d0.plusDays(2), d0.plusDays(4), d0.plusDays(7))
    val (full, plan) = disjointDatesCube(dates)

    val singleFile = Files.createDirectories(tempDir.resolve("single")).resolve("disjoint.zarr").toString
    val singleItem = zarr.ZarrWriter.saveZarr(full, singleFile, new ZarrOptions)

    val shardedFile = Files.createDirectories(tempDir.resolve("sharded")).resolve("disjoint.zarr").toString
    val initOpts = new ZarrOptions
    initOpts.setShardPlan(plan)
    val init = zarr.ZarrWriter.initZarr(full.metadata, shardedFile, initOpts)
    assertTrue(init.initialisedOutput)
    assertTrue(init.isStaged)
    assertTrue(Files.exists(Paths.get(shardedFile, zarr.ZarrWriter.StagingDirName)))

    val cachedBefore = ZarrWriterTest.sc.getPersistentRDDs.keySet
    val results = plan.shards.asScala.map { shard =>
      val opts = new ZarrOptions
      opts.setShard(plan, shard)
      opts.setReference(init)
      zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout = true), shardedFile, opts)
    }.toList
    assertTrue(ZarrWriterTest.sc.getPersistentRDDs.keySet.subsetOf(cachedBefore), "staged shards must not leave cached RDDs behind")
    assertEquals(0L, results(2).tilesWritten)
    assertEquals(0, results(2).timeAxis.length)
    assertEquals(2, results(0).timeAxis.length)
    assertEquals(2, results(1).timeAxis.length)
    assertEquals(2, results(3).timeAxis.length)

    // Finalizing staged store without shard results must fail loudly
    assertThrows(classOf[IllegalStateException], () => zarr.ZarrWriter.finalizeZarr(shardedFile, init))

    val shardedItem = zarr.ZarrWriter.finalizeZarr(shardedFile, init, results.asJava)
    assertFalse(Files.exists(Paths.get(shardedFile, zarr.ZarrWriter.StagingDirName)), "staging dir must be removed on finalize")
    assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
    assertRoundTripEquals(singleFile, shardedFile, "disjoint")
    assertEquals(singleItem.startDatetime, shardedItem.startDatetime)
    assertEquals(singleItem.endDatetime, shardedItem.endDatetime)
    assertEquals(singleItem.projectedExtent, shardedItem.projectedExtent)
    assertEquals(singleItem.assets.get("openEO").cellType, shardedItem.assets.get("openEO").cellType)
    assertEquals(shardedFile, shardedItem.assets.get("openEO").href)
  }

  @Test
  def testDirectInitWithKnownTimeAxisAndDisjointShards(@TempDir tempDir: Path): Unit = {
    val d0 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val dates = Seq(d0, d0.plusDays(1), d0.plusDays(2), d0.plusDays(4), d0.plusDays(7))
    val (full, plan) = disjointDatesCube(dates)

    // Without a sparse partitioner and with multiple instants, knownTimeAxis is None
    assertEquals(None, ShardPlanner.knownTimeAxis(full, plan))

    // With a single-instant KeyBounds, knownTimeAxis derives the instant without a partitioner
    val singleInstantBounds = KeyBounds(SpaceTimeKey(0, 0, d0.toInstant.toEpochMilli), SpaceTimeKey(3, 3, d0.toInstant.toEpochMilli))
    val singleInstantRdd = ContextRDD(full, full.metadata.copy(bounds = singleInstantBounds))
    assertArrayEquals(Array(d0.toInstant.toEpochMilli), ShardPlanner.knownTimeAxis(singleInstantRdd, plan).get)

    // Attach a SparseSpaceTimePartitioner (like FileLayerProvider does)
    val allKeys = full.keys.collect()
    val indices = allKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 4)).distinct.sorted
    val sparsePartitioner = SpacePartitioner(full.metadata.bounds)(SpaceTimeKey.Boundable, scala.reflect.ClassTag(classOf[SpaceTimeKey]),
      new SparseSpaceTimePartitioner(indices, indexReduction = 4, theKeys = Some(allKeys)))
    val sparseFull = ContextRDD(full.partitionBy(sparsePartitioner), full.metadata)

    val known = ShardPlanner.knownTimeAxis(sparseFull, plan)
    assertTrue(known.isDefined)
    assertArrayEquals(dates.map(_.toInstant.toEpochMilli).toArray, known.get)

    // Temporal KeyBounds narrowing (e.g. filter_temporal) narrows knownTimeAxis
    val narrowedBounds = KeyBounds(SpaceTimeKey(0, 0, dates(1).toInstant.toEpochMilli), SpaceTimeKey(3, 3, dates(3).toInstant.toEpochMilli))
    val narrowedRdd = ContextRDD(sparseFull, sparseFull.metadata.copy(bounds = narrowedBounds))
    assertArrayEquals(Array(dates(1), dates(2), dates(3)).map(_.toInstant.toEpochMilli), ShardPlanner.knownTimeAxis(narrowedRdd, plan).get)

    // Spatial crop narrowing (e.g. filter_bbox on shard 0 only) narrows knownTimeAxis to shard 0's dates
    val shard0Plan = ShardPlanner.planShards(sparseFull.metadata, plan.shards.get(0).extent, 64)
    assertArrayEquals(Array(dates(0), dates(3)).map(_.toInstant.toEpochMilli), ShardPlanner.knownTimeAxis(sparseFull, shard0Plan).get)

    // Write sharded in direct mode using knownTimeAxis
    val singleFile = Files.createDirectories(tempDir.resolve("single")).resolve("direct.zarr").toString
    val singleItem = zarr.ZarrWriter.saveZarr(full, singleFile, new ZarrOptions)

    val shardedFile = Files.createDirectories(tempDir.resolve("sharded")).resolve("direct.zarr").toString
    val initOpts = new ZarrOptions
    initOpts.setShardPlan(plan)
    initOpts.setTimeAxis(known.get)
    val init = zarr.ZarrWriter.initZarr(sparseFull.metadata, shardedFile, initOpts)
    assertTrue(init.initialisedOutput)
    assertFalse(init.isStaged)
    assertFalse(Files.exists(Paths.get(shardedFile, zarr.ZarrWriter.StagingDirName)))

    val results = plan.shards.asScala.map { shard =>
      val opts = new ZarrOptions
      opts.setShard(plan, shard)
      opts.setReference(init)
      zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout = true), shardedFile, opts)
    }.toList
    val shardedItem = zarr.ZarrWriter.finalizeZarr(shardedFile, init, results.asJava)

    assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
    assertRoundTripEquals(singleFile, shardedFile, "direct")
    assertEquals(singleItem.startDatetime, shardedItem.startDatetime)
    assertEquals(singleItem.endDatetime, shardedItem.endDatetime)
    assertEquals(singleItem.projectedExtent, shardedItem.projectedExtent)
  }

  @Test
  def testStagedShardedWriteWithNegativeEpochTimestamp(@TempDir tempDir: Path): Unit = {
    val dates = Seq(
      ZonedDateTime.parse("1969-12-25T00:00:00Z"),
      ZonedDateTime.parse("1970-01-01T00:00:00Z"),
      ZonedDateTime.parse("1990-01-02T00:00:00Z"),
      ZonedDateTime.parse("1990-01-05T00:00:00Z"),
      ZonedDateTime.parse("1990-01-09T00:00:00Z")
    )
    val (full, plan) = disjointDatesCube(dates)

    val singleFile = Files.createDirectories(tempDir.resolve("single")).resolve("neg.zarr").toString
    zarr.ZarrWriter.saveZarr(full, singleFile, new ZarrOptions)

    val shardedFile = Files.createDirectories(tempDir.resolve("sharded")).resolve("neg.zarr").toString
    val initOpts = new ZarrOptions
    initOpts.setShardPlan(plan)
    val init = zarr.ZarrWriter.initZarr(full.metadata, shardedFile, initOpts)
    val results = plan.shards.asScala.map { shard =>
      val opts = new ZarrOptions
      opts.setShard(plan, shard)
      opts.setReference(init)
      zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout = false), shardedFile, opts)
    }.toList
    zarr.ZarrWriter.finalizeZarr(shardedFile, init, results.asJava)

    assertSameStore(Paths.get(singleFile), Paths.get(shardedFile))
    assertRoundTripEquals(singleFile, shardedFile, "neg")
  }

  @Test
  def testAbortZarrRemovesUnfinalizedDirectory(@TempDir tempDir: Path): Unit = {
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564388, 6659412, 564388 + 256, 6659412 + 256), CRS.fromName("EPSG:3857"),
      dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"), ZonedDateTime.parse("1990-01-04T00:00:00Z"))))
    val plan = ShardPlanner.planShards(full.metadata, null, 128)
    val shardedFile = (tempDir / "aborted.zarr").toString()
    val initOpts = new ZarrOptions
    initOpts.setShardPlan(plan)
    zarr.ZarrWriter.initZarr(full.metadata, shardedFile, initOpts)
    assertTrue(Files.exists(Paths.get(shardedFile)))
    zarr.ZarrWriter.abortZarr(shardedFile)
    assertFalse(Files.exists(Paths.get(shardedFile)))
  }

  /** Minimal thread-safe in-memory S3Client supporting the subset used by zarr-java S3Store and ZarrWriter. */
  private class InMemoryS3Client extends S3Client {
    val objects = new ConcurrentHashMap[String, Array[Byte]]()
    private def fullKey(bucket: String, key: String): String = s"$bucket/$key"

    override def serviceName(): String = "s3"
    override def close(): Unit = ()

    override def putObject(req: PutObjectRequest, body: RequestBody): PutObjectResponse = {
      val in = body.contentStreamProvider().newStream()
      try {
        objects.put(fullKey(req.bucket(), req.key()), in.readAllBytes())
      } finally {
        in.close()
      }
      PutObjectResponse.builder().build()
    }

    override def getObject(req: GetObjectRequest): ResponseInputStream[GetObjectResponse] = {
      val data = objects.get(fullKey(req.bucket(), req.key()))
      if (data == null) throw NoSuchKeyException.builder().message(req.key()).build()
      new ResponseInputStream[GetObjectResponse](
        GetObjectResponse.builder().contentLength(data.length.toLong).build(),
        AbortableInputStream.create(new ByteArrayInputStream(data))
      )
    }

    override def headObject(req: HeadObjectRequest): HeadObjectResponse = {
      val data = objects.get(fullKey(req.bucket(), req.key()))
      if (data == null) throw NoSuchKeyException.builder().message(req.key()).build()
      HeadObjectResponse.builder().contentLength(data.length.toLong).build()
    }

    override def copyObject(req: CopyObjectRequest): CopyObjectResponse = {
      val data = objects.get(fullKey(req.sourceBucket(), req.sourceKey()))
      if (data == null) throw NoSuchKeyException.builder().message(req.sourceKey()).build()
      objects.put(fullKey(req.destinationBucket(), req.destinationKey()), data.clone())
      CopyObjectResponse.builder().build()
    }

    override def deleteObject(req: DeleteObjectRequest): DeleteObjectResponse = {
      objects.remove(fullKey(req.bucket(), req.key()))
      DeleteObjectResponse.builder().build()
    }

    override def deleteObjects(req: DeleteObjectsRequest): DeleteObjectsResponse = {
      req.delete().objects().asScala.foreach(o => objects.remove(fullKey(req.bucket(), o.key())))
      DeleteObjectsResponse.builder().build()
    }

    override def listObjectsV2(req: ListObjectsV2Request): ListObjectsV2Response = {
      val bucketPrefix = s"${req.bucket()}/"
      val keyPrefix = Option(req.prefix()).getOrElse("")
      val matching = objects.keySet().asScala
        .filter(_.startsWith(bucketPrefix + keyPrefix))
        .map(_.stripPrefix(bucketPrefix))
        .toSeq.sorted
      val contents = matching.map(k => S3Object.builder().key(k).size(objects.get(bucketPrefix + k).length.toLong).build())
      ListObjectsV2Response.builder().contents(contents.asJava).isTruncated(false).build()
    }
  }

  @Test
  def testS3ShardedStagedMatchesUnshardedAndAbortCleansPrefix(): Unit = {
    val fakeS3 = new InMemoryS3Client
    val prevProvider = zarr.ZarrWriter.s3ClientProvider
    zarr.ZarrWriter.s3ClientProvider = _ => fakeS3
    try {
      val d0 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
      val dates = Seq(d0, d0.plusDays(1), d0.plusDays(2), d0.plusDays(4), d0.plusDays(7))
      val (full, plan) = disjointDatesCube(dates)

      val singleS3 = "s3://job-bucket/jobs/single/out.zarr"
      val singleItem = zarr.ZarrWriter.saveZarr(full, singleS3, new ZarrOptions)
      assertEquals(singleS3, singleItem.assets.get("openEO").href)

      val shardedS3 = "s3://job-bucket/jobs/sharded/out.zarr"
      val initOpts = new ZarrOptions
      initOpts.setShardPlan(plan)
      val init = zarr.ZarrWriter.initZarr(full.metadata, shardedS3, initOpts)
      assertTrue(init.isStaged)

      val results = plan.shards.asScala.map { shard =>
        val opts = new ZarrOptions
        opts.setShard(plan, shard)
        opts.setReference(init)
        zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout = true), shardedS3, opts)
      }.toList

      val shardedItem = zarr.ZarrWriter.finalizeZarr(shardedS3, init, results.asJava)
      assertEquals(shardedS3, shardedItem.assets.get("openEO").href)
      assertEquals(singleItem.startDatetime, shardedItem.startDatetime)
      assertEquals(singleItem.endDatetime, shardedItem.endDatetime)
      assertEquals(singleItem.projectedExtent, shardedItem.projectedExtent)

      def relativeS3Entries(prefix: String): Map[String, Array[Byte]] =
        fakeS3.objects.asScala.collect {
          case (k, v) if k.startsWith(prefix) => k.stripPrefix(prefix) -> v
        }.toMap

      val singleEntries = relativeS3Entries("job-bucket/jobs/single/out.zarr/")
      val shardedEntries = relativeS3Entries("job-bucket/jobs/sharded/out.zarr/")
      assertTrue(singleEntries.nonEmpty)
      assertFalse(shardedEntries.keys.exists(_.startsWith(zarr.ZarrWriter.StagingDirName)),
        "staging prefix must be removed on S3 finalize")
      assertEquals(singleEntries.keySet, shardedEntries.keySet)
      singleEntries.foreach { case (rel, expectedBytes) =>
        assertArrayEquals(expectedBytes, shardedEntries(rel), s"S3 object mismatch at $rel")
      }

      // Put a sibling object that shares the string prefix without '/' to verify abortZarr does not delete it
      fakeS3.objects.put("job-bucket/jobs/sharded/out.zarr.zip", Array[Byte](1, 2, 3))
      zarr.ZarrWriter.abortZarr(shardedS3)
      assertTrue(relativeS3Entries("job-bucket/jobs/sharded/out.zarr/").isEmpty)
      assertTrue(fakeS3.objects.containsKey("job-bucket/jobs/sharded/out.zarr.zip"))
    } finally {
      zarr.ZarrWriter.s3ClientProvider = prevProvider
    }
  }

  @Test
  def testAtomicFilesystemStoreSpeculationSafeConcurrentWrites(@TempDir tempDir: Path): Unit = {
    val store = new AtomicFilesystemStore(tempDir)
    val keys = Array("band0", "c", "0", "0", "0")
    // Two distinct large payloads so a torn or truncated concurrent write would be detected immediately
    val payloadA = Array.tabulate[Byte](65536)(i => ((i * 31 + 7) & 0xff).toByte)
    val payloadB = Array.tabulate[Byte](65536)(i => ((i * 17 + 13) & 0xff).toByte)
    store.set(keys, ByteBuffer.wrap(payloadA))

    val errors = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val writers = (0 until 6).map { w =>
      new Thread(() => {
        val payload = if (w % 2 == 0) payloadA else payloadB
        var i = 0
        while (i < 40 && errors.isEmpty) {
          try {
            store.set(keys, ByteBuffer.wrap(payload))
          } catch {
            case t: Throwable => errors.add(t)
          }
          i += 1
        }
      })
    }
    val reader = new Thread(() => {
      var i = 0
      while (i < 200 && errors.isEmpty) {
        try {
          val buf = store.get(keys)
          if (buf == null) {
            errors.add(new AssertionError("Concurrent reader observed missing chunk file"))
          } else {
            val bytes = new Array[Byte](buf.remaining())
            buf.get(bytes)
            if (!util.Arrays.equals(bytes, payloadA) && !util.Arrays.equals(bytes, payloadB)) {
              errors.add(new AssertionError(s"Concurrent reader observed corrupted/torn chunk of length ${bytes.length}"))
            }
          }
        } catch {
          case t: Throwable => errors.add(t)
        }
        i += 1
      }
    })

    writers.foreach(_.start())
    reader.start()
    writers.foreach(_.join(30000))
    reader.join(30000)

    assertTrue(errors.isEmpty, s"Concurrent atomic writes failed: ${errors.asScala.mkString("; ")}")
    val leftoverTmps = Files.walk(tempDir).iterator().asScala.filter(_.getFileName.toString.endsWith(".tmp")).toList
    assertTrue(leftoverTmps.isEmpty, s"No leftover .tmp files expected, found: $leftoverTmps")
  }
}
