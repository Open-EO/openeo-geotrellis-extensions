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
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertFalse, assertNull, assertThrows, assertTrue}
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

  private def listChunkFiles(root: String, relPath: String): Set[String] = {
    val chunkRoot = Paths.get(root, relPath, "c")
    if (!Files.exists(chunkRoot)) return Set.empty
    val stream = Files.walk(chunkRoot)
    try {
      stream.iterator().asScala
        .filter(Files.isRegularFile(_))
        .map(p => chunkRoot.relativize(p).toString.replace('\\', '/'))
        .toSet
    } finally stream.close()
  }

  /** Checks the generic Zarr v3 array metadata (plain or sharded) and returns it. */
  private def assertArray(node: JMap, shape: util.List[Integer], chunks: util.List[Integer], dims: util.List[String],
                          fillValue: Any, innerChunks: Option[util.List[Integer]] = None): JMap = {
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
    innerChunks match {
      case None =>
        assertBytesZstdCodecs(codecs)
      case Some(expectedInner) =>
        assertEquals(1, codecs.size())
        assertEquals("sharding_indexed", codecs.get(0).get("name"))
        val shardConfig = map(codecs.get(0), "configuration")
        assertEquals(expectedInner, shardConfig.get("chunk_shape"))
        assertEquals("end", shardConfig.get("index_location"))
        assertBytesZstdCodecs(shardConfig.get("codecs").asInstanceOf[util.List[JMap]])
        val indexCodecs = shardConfig.get("index_codecs").asInstanceOf[util.List[JMap]]
        assertEquals(2, indexCodecs.size())
        assertEquals("bytes", indexCodecs.get(0).get("name"))
        assertEquals("crc32c", indexCodecs.get(1).get("name"))
    }
    assertFalse(map(node, "attributes").containsKey("_ARRAY_DIMENSIONS"))
    node
  }

  private def assertBytesZstdCodecs(codecs: util.List[JMap]): Unit = {
    assertEquals(2, codecs.size())
    assertEquals("bytes", codecs.get(0).get("name"))
    val bytesConfig = map(codecs.get(0), "configuration")
    if (bytesConfig != null) assertEquals("little", bytesConfig.get("endian"))
    assertEquals("zstd", codecs.get(1).get("name"))
    assertEquals(3, map(codecs.get(1), "configuration").get("level"))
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

      val node = assertArray(readNode(filename, filePrefix), util.Arrays.asList(1024, 2048), util.Arrays.asList(1024, 2048),
        util.Arrays.asList("y", "x"), expectedFill, innerChunks = Some(util.Arrays.asList(256, 256)))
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
      // Default sharding packs all 4x8 chunks into a single shard file instead of 32 small files
      assertEquals(Set("0/0"), listChunkFiles(filename, filePrefix))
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
        val node = assertArray(readNode(filename, band), util.Arrays.asList(1024, 2048), util.Arrays.asList(1024, 2048),
          util.Arrays.asList("y", "x"), expectedFill, innerChunks = Some(util.Arrays.asList(256, 256)))
        assertDataAttributes(node, "EPSG:4326", util.Arrays.asList(1024, 2048), m.extent, temporal = false)
        // All-fill-value shards (e.g. B02/B04 on BitArrayTile where even values map to 0) are omitted
        val shardFiles = listChunkFiles(filename, band)
        assertTrue(shardFiles.subsetOf(Set("0/0")), s"Unexpected shards for $band: $shardFiles")
      }
      assertEquals(Set("0/0"), listChunkFiles(filename, "B01"))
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
    assertEquals(util.Arrays.asList(rows, cols), map(map(node, "chunk_grid"), "configuration").get("chunk_shape"))
    val codecs = node.get("codecs").asInstanceOf[util.List[JMap]]
    assertEquals("sharding_indexed", codecs.get(0).get("name"))
    assertEquals(util.Arrays.asList(tileSize, tileSize), map(codecs.get(0), "configuration").get("chunk_shape"))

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
        val node = assertArray(readNode(filename, prefix), util.Arrays.asList(2, 256, 256), util.Arrays.asList(1, 256, 256),
          util.Arrays.asList("time", "y", "x"), expectedFill(pixeltype),
          innerChunks = Some(util.Arrays.asList(1, tileRows, tileCols)))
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

        assertEquals(Set("0/0/0", "1/0/0"), listChunkFiles(filename, prefix))
        val zarrArray = ZArray.open(Paths.get(filename, prefix))
        assertArrayEquals(Array(2L, 256L, 256L), zarrArray.metadata().shape)
        assertEquals(2 * 256 * 256, zarrArray.read().getSize)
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

  @Test
  def testShardingDisabled(@TempDir tempDir: Path): Unit = {
    val layoutCols = 4
    val layoutRows = 2
    val intImage = LayerFixtures.createTextImage(layoutCols * 256, layoutRows * 256)
    val tile = IntArrayTile(intImage.map(_.toInt), layoutCols * 256, layoutRows * 256)
    val rdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile), TileLayout(layoutCols, layoutRows, 256, 256), LatLng)

    val options = new ZarrOptions
    options.setShardingEnabled(false)
    val filename = (tempDir / "unsharded.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, filename, options)

    assertArray(readNode(filename, "unsharded"), util.Arrays.asList(512, 1024), util.Arrays.asList(256, 256),
      util.Arrays.asList("y", "x"), Int.MinValue, innerChunks = None)
    val expectedChunks = (for (r <- 0 until layoutRows; c <- 0 until layoutCols) yield s"$r/$c").toSet
    assertEquals(expectedChunks, listChunkFiles(filename, "unsharded"))
    for (row <- 0 until layoutRows; col <- 0 until layoutCols) {
      readChunkIfPresent(filename, "unsharded", row, col).foreach(c => assertEquals(256 * 256 * 4, c.length))
    }
    assertRoundTrip(filename, "unsharded", tile)
  }

  @Test
  def testCustomShardAndChunkSizeSpatial(@TempDir tempDir: Path): Unit = {
    val layoutCols = 8
    val layoutRows = 4
    val cols = layoutCols * 256
    val rows = layoutRows * 256
    val values = Array.tabulate(rows * cols)(i => (i % 10000).toFloat / 100.0f)
    val tile = FloatArrayTile(values, cols, rows)
    val band2 = tile.mapDouble(v => v * 2.0 + 1.0)
    val rdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile, band2), TileLayout(layoutCols, layoutRows, 256, 256), LatLng)

    val options = new ZarrOptions
    options.setBands(2, new util.ArrayList(util.Arrays.asList("B04", "B08")))
    // Also verify passing "t" on a spatial cube is gracefully ignored
    options.setShardSize(Map[String, Integer]("t" -> 1, "y" -> 512, "x" -> 512).asJava)
    options.setChunkSize(Map[String, Integer]("t" -> 1, "y" -> 128, "x" -> 128).asJava)

    val filename = (tempDir / "customShards.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, filename, options)

    val expectedShards = (for (sy <- 0 until 2; sx <- 0 until 4) yield s"$sy/$sx").toSet
    for ((band, expected) <- Seq("B04" -> tile, "B08" -> band2)) {
      assertArray(readNode(filename, band), util.Arrays.asList(rows, cols), util.Arrays.asList(512, 512),
        util.Arrays.asList("y", "x"), "NaN", innerChunks = Some(util.Arrays.asList(128, 128)))
      assertEquals(expectedShards, listChunkFiles(filename, band))
      assertRoundTrip(filename, band, expected)
    }

    // Verify partial read across shard boundary via zarr-java
    val arr = ZArray.open(Paths.get(filename, "B04"))
    val sub = arr.read(Array(400L, 400L), Array(256L, 256L))
    for (r <- 0 until 256; c <- 0 until 256) {
      assertEquals(tile.getDouble(400 + c, 400 + r), sub.getDouble(r * 256 + c), 1e-6)
    }
    assertConsolidated(filename, Set("B04", "B08", "x", "y"))
  }

  @Test
  def testTemporalSharding(@TempDir tempDir: Path): Unit = {
    val cols = 512
    val rows = 512
    val baseDate = ZonedDateTime.parse("2023-06-01T00:00:00Z")
    val dates = (0 until 4).map(d => baseDate.plusDays(d))
    val layout = TileLayout(2, 2, 256, 256)

    val perDateTiles: Seq[IntArrayTile] = dates.indices.map { ti =>
      val arr = Array.tabulate(rows * cols)(idx => ti * 1000000 + idx)
      IntArrayTile(arr, cols, rows)
    }

    val baseRdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(perDateTiles.head), layout, LatLng)
    val baseMd = baseRdd.metadata
    val stEntries = perDateTiles.zip(dates).flatMap { case (fullTile, dt) =>
      val single = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(fullTile), layout, LatLng)
      single.collect().map { case (sk, mbt) => (SpaceTimeKey(sk, dt), mbt) }
    }
    val stBounds = geotrellis.layer.KeyBounds(
      SpaceTimeKey(0, 0, dates.head),
      SpaceTimeKey(layout.layoutCols - 1, layout.layoutRows - 1, dates.last)
    )
    val stMetadata = geotrellis.layer.TileLayerMetadata(baseMd.cellType, baseMd.layout, baseMd.extent, baseMd.crs, stBounds)
    val stRdd: MultibandTileLayerRDD[SpaceTimeKey] = ContextRDD(ZarrWriterTest.sc.parallelize(stEntries, 4), stMetadata)

    val options = new ZarrOptions
    options.setShardSize(2, 256, 256)
    options.setChunkSize(1, 128, 128)

    val filename = (tempDir / "temporalShards.zarr").toString()
    zarr.ZarrWriter.saveZarr(stRdd, filename, options)

    assertArray(readNode(filename, "temporalShards"), util.Arrays.asList(4, rows, cols), util.Arrays.asList(2, 256, 256),
      util.Arrays.asList("time", "y", "x"), Int.MinValue, innerChunks = Some(util.Arrays.asList(1, 128, 128)))
    // 4 timestamps / shard_t=2 => 2 temporal shards x 2 y-shards x 2 x-shards = 8 shard files
    val expectedShards = (for (st <- 0 until 2; sy <- 0 until 2; sx <- 0 until 2) yield s"$st/$sy/$sx").toSet
    assertEquals(expectedShards, listChunkFiles(filename, "temporalShards"))

    val zarrArray = ZArray.open(Paths.get(filename, "temporalShards"))
    for (ti <- dates.indices) {
      val slice = zarrArray.read(Array(ti.toLong, 0L, 0L), Array(1L, rows.toLong, cols.toLong))
      val actual = Array.tabulate(rows * cols)(i => slice.getInt(i))
      assertArrayEquals(perDateTiles(ti).toArray(), actual, s"Timestamp $ti differs")
    }
  }

  @Test
  def testNonMultipleTileAndShardSizes(@TempDir tempDir: Path): Unit = {
    val cols = 4 * 256
    val rows = 2 * 256
    val values = Array.tabulate(rows * cols)(i => i)
    val tile = IntArrayTile(values, cols, rows)
    val rdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile), TileLayout(4, 2, 256, 256), LatLng)

    // Case 1: shard_size (384) is NOT a multiple of GeoTrellis tileSize (256), while chunk_size (128) divides shard_size
    val optsSplit = new ZarrOptions
    optsSplit.setShardSize(384, 384)
    optsSplit.setChunkSize(128, 128)
    val fileSplit = (tempDir / "splitTiles.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, fileSplit, optsSplit)

    assertArray(readNode(fileSplit, "splitTiles"), util.Arrays.asList(rows, cols), util.Arrays.asList(384, 384),
      util.Arrays.asList("y", "x"), Int.MinValue, innerChunks = Some(util.Arrays.asList(128, 128)))
    // rows=512 -> ceil(512/384)=2 y-shards, cols=1024 -> ceil(1024/384)=3 x-shards => 6 shards
    assertEquals((for (sy <- 0 until 2; sx <- 0 until 3) yield s"$sy/$sx").toSet, listChunkFiles(fileSplit, "splitTiles"))
    assertRoundTrip(fileSplit, "splitTiles", tile)

    // Case 2: inner chunk_size (512) is LARGER than GeoTrellis tileSize (256)
    val optsLarger = new ZarrOptions
    optsLarger.setShardSize(512, 1024)
    optsLarger.setChunkSize(512, 512)
    val fileLarger = (tempDir / "largerChunks.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, fileLarger, optsLarger)

    assertArray(readNode(fileLarger, "largerChunks"), util.Arrays.asList(rows, cols), util.Arrays.asList(512, 1024),
      util.Arrays.asList("y", "x"), Int.MinValue, innerChunks = Some(util.Arrays.asList(512, 512)))
    assertEquals(Set("0/0"), listChunkFiles(fileLarger, "largerChunks"))
    assertRoundTrip(fileLarger, "largerChunks", tile)

    // Case 3: unsharded with custom chunk_size different from tileSize
    val optsUnshardedCustom = new ZarrOptions
    optsUnshardedCustom.setShardingEnabled(false)
    optsUnshardedCustom.setChunkSize(128, 512)
    val fileUnsharded = (tempDir / "unshardedCustom.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, fileUnsharded, optsUnshardedCustom)

    assertArray(readNode(fileUnsharded, "unshardedCustom"), util.Arrays.asList(rows, cols), util.Arrays.asList(128, 512),
      util.Arrays.asList("y", "x"), Int.MinValue, innerChunks = None)
    assertEquals((for (r <- 0 until 4; c <- 0 until 2) yield s"$r/$c").toSet, listChunkFiles(fileUnsharded, "unshardedCustom"))
    assertRoundTrip(fileUnsharded, "unshardedCustom", tile)
  }

  @Test
  def testAllNoDataShardOmitted(@TempDir tempDir: Path): Unit = {
    val cols = 1024
    val rows = 512
    val noData = -999
    val values = Array.tabulate(rows * cols) { idx =>
      val x = idx % cols
      if (x < 512) idx else noData
    }
    val tile = IntArrayTile(values, cols, rows, IntUserDefinedNoDataCellType(noData))
    val rdd = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile), TileLayout(4, 2, 256, 256), LatLng)

    val options = new ZarrOptions
    options.setShardSize(512, 512)
    options.setChunkSize(256, 256)
    val filename = (tempDir / "sparseShards.zarr").toString()
    zarr.ZarrWriter.saveZarrGeneric(rdd, filename, options)

    // Left shard (0/0) has data; right shard (0/1) is all fill value and should not be written
    assertEquals(Set("0/0"), listChunkFiles(filename, "sparseShards"))
    assertRoundTrip(filename, "sparseShards", tile)
  }

  @Test
  def testResolveBlockLayoutClampingAndDefaults(): Unit = {
    // Large array keeps default 4096x4096 shard size
    val defaultOpts = new ZarrOptions
    val (outerLarge, innerLarge) = zarr.ZarrWriter.resolveBlockLayout(Array(10, 10000, 12000), 256, 256, hasTemp = true, defaultOpts, "float32")
    assertArrayEquals(Array(1, 4096, 4096), outerLarge)
    assertArrayEquals(Array(1, 256, 256), innerLarge.get)

    // Small non-aligned array clamps shard size to ceil(dim / chunk) * chunk
    val (outerSmall, innerSmall) = zarr.ZarrWriter.resolveBlockLayout(Array(300, 200), 256, 256, hasTemp = false, defaultOpts, "float32")
    assertArrayEquals(Array(512, 256), outerSmall)
    assertArrayEquals(Array(256, 256), innerSmall.get)

    // Unusual tile size that does not divide 4096 rounds default shard size down to a valid multiple
    val (outerOdd, innerOdd) = zarr.ZarrWriter.resolveBlockLayout(Array(10000, 10000), 300, 300, hasTemp = false, defaultOpts, "int16")
    assertArrayEquals(Array(3900, 3900), outerOdd)
    assertArrayEquals(Array(300, 300), innerOdd.get)

    // "time" alias is normalized to "t"
    val aliasOpts = new ZarrOptions
    aliasOpts.setShardSize(Map[String, Integer]("time" -> 4, "y" -> 512, "x" -> 512).asJava)
    aliasOpts.setChunkSize(Map[String, Integer]("time" -> 2, "y" -> 256, "x" -> 256).asJava)
    val (outerAlias, innerAlias) = zarr.ZarrWriter.resolveBlockLayout(Array(10, 1024, 1024), 256, 256, hasTemp = true, aliasOpts, "float32")
    assertArrayEquals(Array(4, 512, 512), outerAlias)
    assertArrayEquals(Array(2, 256, 256), innerAlias.get)
  }

  @Test
  def testInvalidShardAndChunkOptions(): Unit = {
    val opts = new ZarrOptions
    assertThrows(classOf[IllegalArgumentException], () => opts.setShardSize(0, 256))
    assertThrows(classOf[IllegalArgumentException], () => opts.setChunkSize(-1, 256))
    assertThrows(classOf[IllegalArgumentException], () => opts.setShardSize(Map[String, Integer]("z" -> 256).asJava))
    assertThrows(classOf[IllegalArgumentException], () => opts.setShardSize(Map[String, Integer]("t" -> 1, "time" -> 1).asJava))
    assertThrows(classOf[IllegalArgumentException], () => opts.setShardSize(Map[String, AnyRef]("x" -> java.lang.Double.valueOf(256.5)).asJava))

    // shard_size not a multiple of chunk_size
    val badMultiple = new ZarrOptions
    badMultiple.setShardSize(500, 512)
    badMultiple.setChunkSize(256, 256)
    assertThrows(classOf[IllegalArgumentException], () =>
      zarr.ZarrWriter.resolveBlockLayout(Array(1024, 1024), 256, 256, hasTemp = false, badMultiple, "float32"))

    // shard_size smaller than chunk_size
    val smallerShard = new ZarrOptions
    smallerShard.setShardSize(128, 128)
    smallerShard.setChunkSize(256, 256)
    assertThrows(classOf[IllegalArgumentException], () =>
      zarr.ZarrWriter.resolveBlockLayout(Array(1024, 1024), 256, 256, hasTemp = false, smallerShard, "float32"))

    // >2 GiB shard buffer rejected cleanly
    val hugeShard = new ZarrOptions
    hugeShard.setShardSize(100, 4096, 4096)
    assertThrows(classOf[IllegalArgumentException], () =>
      zarr.ZarrWriter.resolveBlockLayout(Array(100, 8192, 8192), 256, 256, hasTemp = true, hugeShard, "float32"))
  }
}
