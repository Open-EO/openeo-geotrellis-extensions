package org.openeo.geotrellis.zarr

import better.files.File.apply
import com.bc.zarr.{ZarrArray, ZarrUtils}
import com.bc.zarr.storage.FileSystemStore
import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.{CellSize, GridBounds, BitArrayTile, ByteArrayTile, DoubleArrayTile, FloatArrayTile, FloatConstantNoDataCellType, IntArrayTile, MultibandTile, ShortArrayTile, Tile, TileLayout, UByteArrayTile, UShortArrayTile}
import geotrellis.spark._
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
import org.openeo.geotrellis.{LayerFixtures, PixelType, ProjectedPolygons, zarr}
import org.openeo.geotrelliscommon.DataCubeParameters
import org.openeo.opensearch.OpenSearchResponses
import org.slf4j.{Logger, LoggerFactory}

import java.io.InputStreamReader
import java.nio.file.{Files, Path, Paths}
import java.time.ZonedDateTime
import java.util.Collections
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

  @Test
  def testWriteSingleBandRDD(@TempDir tempDir: Path): Unit ={
    val layoutCols = 8
    val layoutRows = 4

    def testInput(multibandTile: MultibandTile, filePrefix:String): Unit = {
      val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, multibandTile, TileLayout(layoutCols, layoutRows, 256, 256), LatLng)
      val zarrOptions = new ZarrOptions

      val filename = (tempDir / (filePrefix+".zarr")).toString()
      zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD, filename, zarrOptions)

      val store = new FileSystemStore(filename, null)
      val inputStream = store.getInputStream(filePrefix+"/.zattrs")
      assertTrue(inputStream != null)
      val attr = ZarrUtils.fromJson(new InputStreamReader(inputStream), classOf[java.util.Map[_, _]])
      assertTrue(attr.containsKey("_ARRAY_DIMENSIONS"))
      val dim = attr.get("_ARRAY_DIMENSIONS")
      assertTrue(dim.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(2, dim.asInstanceOf[java.util.ArrayList[String]].size())
      assertTrue(dim.asInstanceOf[java.util.ArrayList[String]].contains("x"))
      assertTrue(dim.asInstanceOf[java.util.ArrayList[String]].contains("y"))
      assertTrue(attr.containsKey("_CRS"))
      val crs = attr.get("_CRS")
      assertTrue(crs.isInstanceOf[java.util.Map[_, _]])
      assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("wkt"))
      assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("code"))
      assertEquals("EPSG:4326", crs.asInstanceOf[java.util.Map[_, _]].get("code"))
      assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("proj:shape"))
      val shape = crs.asInstanceOf[java.util.Map[_, _]].get("proj:shape")
      assertEquals(java.util.Arrays.asList(1024, 2048), shape)
      assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("proj:bbox"))
      val bbox = crs.asInstanceOf[java.util.Map[_, _]].get("proj:bbox")
      assertBboxEquals(tileLayerRDD.metadata.extent, bbox)

      assertTrue(attr.containsKey("extent"))
      val extent = attr.get("extent")
      assertTrue(extent.isInstanceOf[java.util.Map[_, _]])
      assertTrue(extent.asInstanceOf[java.util.Map[_, _]].containsKey("spatial"))


      val inputStreamX = store.getInputStream("x/.zattrs")
      assertTrue(inputStreamX != null)
      val attrX = ZarrUtils.fromJson(new InputStreamReader(inputStreamX), classOf[java.util.Map[_, _]])
      assertTrue(attrX.containsKey("_ARRAY_DIMENSIONS"))
      val dimX = attrX.get("_ARRAY_DIMENSIONS")
      assertTrue(dimX.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(1, dimX.asInstanceOf[java.util.ArrayList[String]].size())

      val inputStreamY = store.getInputStream("y/.zattrs")
      assertTrue(inputStreamY != null)
      val attrY = ZarrUtils.fromJson(new InputStreamReader(inputStreamY), classOf[java.util.Map[_, _]])
      assertTrue(attrY.containsKey("_ARRAY_DIMENSIONS"))
      val dimY = attrY.get("_ARRAY_DIMENSIONS")
      assertTrue(dimY.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(1, dimY.asInstanceOf[java.util.ArrayList[String]].size())

      val inputStreamZarray = store.getInputStream(filePrefix+"/.zarray")
      assertTrue(inputStreamZarray!=null)
      val zarray = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarray), classOf[java.util.Map[_, _]])
      assertTrue(zarray.containsKey("shape"))
      assertEquals(java.util.Arrays.asList(1024,2048),zarray.get("shape"))
      assertTrue(zarray.containsKey("chunks"))

      val inputStreamZmetadata = store.getInputStream(".zmetadata")
      assertTrue(inputStreamZmetadata!=null)
      val zmetadata = ZarrUtils.fromJson(new InputStreamReader(inputStreamZmetadata), classOf[java.util.Map[String, java.util.Map[String,_]]])
      assertTrue(zmetadata.containsKey("metadata"))
      val metadata = zmetadata.get("metadata")
      assertEquals(metadata.size(),7)
      assertTrue(metadata.containsKey(".zgroup"))
      assertTrue(metadata.containsKey(filePrefix+"/.zarray"))
      assertTrue(metadata.containsKey(filePrefix+"/.zattrs"))
      assertFalse(metadata.containsKey(filePrefix+"/.zgroup"))
      assertTrue(metadata.containsKey("x/.zarray"))
      assertTrue(metadata.containsKey("x/.zattrs"))
      assertTrue(metadata.containsKey("y/.zarray"))
      assertTrue(metadata.containsKey("y/.zattrs"))
    }
    val intImage = LayerFixtures.createTextImage( layoutCols*256, layoutRows*256)
    val imageTile = BitArrayTile(Array.concat(Array.fill[Byte](layoutCols*layoutRows*4096){0},Array.fill[Byte](layoutCols*layoutRows*4096){1}),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile),"bitOut")
    val imageTile0 = ByteArrayTile(intImage,layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile0),"byteOut")
    val imageTile1 = UByteArrayTile(intImage,layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile1),"uByteOut")
    val imageTile2 = FloatArrayTile(intImage.map(_.toFloat),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile2),"floutOut")
    val imageTile3 = ShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile3),"shortOut")
    val imageTile4 = UShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile4),"uShortOut")
    val imageTile5 = DoubleArrayTile(intImage.map(_.toDouble),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile5),"doubleOut")
    val imageTile6 = IntArrayTile(intImage.map(_.toInt),layoutCols*256, layoutRows*256)
    testInput(MultibandTile(imageTile6),"intOut")
  }


  @Test
  def testWriteMultiBandRDD(@TempDir tempDir: Path): Unit ={
    val layoutCols = 8
    val layoutRows = 4

    def testInput(tile: Tile, filePrefix:String): Unit = {

      val secondBand = tile.map { x => if (x >= 5) 10 else 100 }
      val thirdBand = tile.map { x => if (x >= 5) 50 else 200 }
      val zarrOptions = new ZarrOptions
      zarrOptions.setBands(3, new java.util.ArrayList(java.util.Arrays.asList("B01", "B02", "B04")))

      val tileLayerRDD = TileLayerRDDBuilders.createMultibandTileLayerRDD(ZarrWriterTest.sc, MultibandTile(tile, secondBand, thirdBand), TileLayout(layoutCols, layoutRows, 256, 256), LatLng)
      val filename = (tempDir / (filePrefix+".zarr")).toString()
      zarr.ZarrWriter.saveZarrGeneric(tileLayerRDD.withContext {
        _.repartition(layoutCols * layoutRows)
      }, filename, zarrOptions)

      val store = new FileSystemStore(filename, null)

      val inputStreamB01 = store.getInputStream("B01/.zattrs")
      assertTrue(inputStreamB01 != null)
      val attrB01 = ZarrUtils.fromJson(new InputStreamReader(inputStreamB01), classOf[java.util.Map[_, _]])
      assertTrue(attrB01.containsKey("_ARRAY_DIMENSIONS"))
      val dimB01 = attrB01.get("_ARRAY_DIMENSIONS")
      assertTrue(dimB01.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(2, dimB01.asInstanceOf[java.util.ArrayList[String]].size())
      assertTrue(dimB01.asInstanceOf[java.util.ArrayList[String]].contains("x"))
      assertTrue(dimB01.asInstanceOf[java.util.ArrayList[String]].contains("y"))
      assertTrue(attrB01.containsKey("_CRS"))
      val crsB01 = attrB01.get("_CRS")
      assertTrue(crsB01.isInstanceOf[java.util.Map[_, _]])
      assertTrue(crsB01.asInstanceOf[java.util.Map[_, _]].containsKey("wkt"))
      assertTrue(crsB01.asInstanceOf[java.util.Map[_, _]].containsKey("code"))
      assertEquals("EPSG:4326", crsB01.asInstanceOf[java.util.Map[_, _]].get("code"))
      assertTrue(crsB01.asInstanceOf[java.util.Map[_, _]].containsKey("proj:shape"))
      val shapeB01 = crsB01.asInstanceOf[java.util.Map[_, _]].get("proj:shape")
      assertEquals(java.util.Arrays.asList(1024, 2048), shapeB01)
      assertTrue(crsB01.asInstanceOf[java.util.Map[_, _]].containsKey("proj:bbox"))
      val bboxB01 = crsB01.asInstanceOf[java.util.Map[_, _]].get("proj:bbox")
      assertBboxEquals(tileLayerRDD.metadata.extent, bboxB01)
      assertTrue(attrB01.containsKey("extent"))
      val extentB01 = attrB01.get("extent")
      assertTrue(extentB01.isInstanceOf[java.util.Map[_, _]])
      assertTrue(extentB01.asInstanceOf[java.util.Map[_, _]].containsKey("spatial"))

      val inputStreamZarrayB1 = store.getInputStream("B01/.zarray")
      assertTrue(inputStreamZarrayB1 != null)
      val zarrayB01 = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarrayB1), classOf[java.util.Map[_, _]])
      assertTrue(zarrayB01.containsKey("shape"))
      assertEquals(java.util.Arrays.asList(1024, 2048), zarrayB01.get("shape"))
      assertTrue(zarrayB01.containsKey("chunks"))
      assertEquals(java.util.Arrays.asList(256, 256), zarrayB01.get("chunks"))

      assertNull(store.getInputStream("B01/.zgroup"))

      val inputStreamB02 = store.getInputStream("B02/.zattrs")
      assertTrue(inputStreamB02 != null)
      val attrB02 = ZarrUtils.fromJson(new InputStreamReader(inputStreamB02), classOf[java.util.Map[_, _]])
      assertTrue(attrB02.containsKey("_ARRAY_DIMENSIONS"))
      val dimB02 = attrB02.get("_ARRAY_DIMENSIONS")
      assertTrue(dimB02.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(2, dimB02.asInstanceOf[java.util.ArrayList[String]].size())
      assertTrue(dimB02.asInstanceOf[java.util.ArrayList[String]].contains("x"))
      assertTrue(dimB02.asInstanceOf[java.util.ArrayList[String]].contains("y"))
      assertTrue(attrB02.containsKey("_CRS"))
      val crsB02 = attrB02.get("_CRS")
      assertTrue(crsB02.isInstanceOf[java.util.Map[_, _]])
      assertTrue(crsB02.asInstanceOf[java.util.Map[_, _]].containsKey("wkt"))
      assertTrue(crsB02.asInstanceOf[java.util.Map[_, _]].containsKey("code"))
      assertEquals("EPSG:4326", crsB02.asInstanceOf[java.util.Map[_, _]].get("code"))
      assertTrue(crsB02.asInstanceOf[java.util.Map[_, _]].containsKey("proj:shape"))
      val shapeB02 = crsB02.asInstanceOf[java.util.Map[_, _]].get("proj:shape")
      assertEquals(java.util.Arrays.asList(1024, 2048), shapeB02)
      assertTrue(crsB02.asInstanceOf[java.util.Map[_, _]].containsKey("proj:bbox"))
      val bboxB02 = crsB02.asInstanceOf[java.util.Map[_, _]].get("proj:bbox")
      assertBboxEquals(tileLayerRDD.metadata.extent, bboxB02)
      assertTrue(attrB02.containsKey("extent"))
      val extentB02 = attrB02.get("extent")
      assertTrue(extentB02.isInstanceOf[java.util.Map[_, _]])
      assertTrue(extentB02.asInstanceOf[java.util.Map[_, _]].containsKey("spatial"))

      val inputStreamZarrayB2 = store.getInputStream("B02/.zarray")
      assertTrue(inputStreamZarrayB2 != null)
      val zarrayB02 = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarrayB2), classOf[java.util.Map[_, _]])
      assertTrue(zarrayB02.containsKey("shape"))
      assertEquals(java.util.Arrays.asList(1024, 2048), zarrayB02.get("shape"))
      assertTrue(zarrayB02.containsKey("chunks"))
      assertEquals(java.util.Arrays.asList(256, 256), zarrayB02.get("chunks"))

      assertNull(store.getInputStream("B02/.zgroup"))

      val inputStreamB04 = store.getInputStream("B04/.zattrs")
      assertTrue(inputStreamB04 != null)
      val attrB04 = ZarrUtils.fromJson(new InputStreamReader(inputStreamB04), classOf[java.util.Map[_, _]])
      assertTrue(attrB04.containsKey("_ARRAY_DIMENSIONS"))
      val dimB04 = attrB04.get("_ARRAY_DIMENSIONS")
      assertTrue(dimB04.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(2, dimB04.asInstanceOf[java.util.ArrayList[String]].size())
      assertTrue(dimB04.asInstanceOf[java.util.ArrayList[String]].contains("x"))
      assertTrue(dimB04.asInstanceOf[java.util.ArrayList[String]].contains("y"))
      assertTrue(attrB04.containsKey("_CRS"))
      val crsB04 = attrB04.get("_CRS")
      assertTrue(crsB04.isInstanceOf[java.util.Map[_, _]])
      assertTrue(crsB04.asInstanceOf[java.util.Map[_, _]].containsKey("wkt"))
      assertTrue(crsB04.asInstanceOf[java.util.Map[_, _]].containsKey("code"))
      assertEquals("EPSG:4326", crsB04.asInstanceOf[java.util.Map[_, _]].get("code"))
      assertTrue(crsB04.asInstanceOf[java.util.Map[_, _]].containsKey("proj:shape"))
      val shapeB04 = crsB04.asInstanceOf[java.util.Map[_, _]].get("proj:shape")
      assertEquals(java.util.Arrays.asList(1024, 2048), shapeB04)
      assertTrue(crsB04.asInstanceOf[java.util.Map[_, _]].containsKey("proj:bbox"))
      val bboxB04 = crsB04.asInstanceOf[java.util.Map[_, _]].get("proj:bbox")
      assertBboxEquals(tileLayerRDD.metadata.extent, bboxB04)
      assertTrue(attrB04.containsKey("extent"))
      val extentB04 = attrB04.get("extent")
      assertTrue(extentB04.isInstanceOf[java.util.Map[_, _]])
      assertTrue(extentB04.asInstanceOf[java.util.Map[_, _]].containsKey("spatial"))

      val inputStreamZarrayB4 = store.getInputStream("B04/.zarray")
      assertTrue(inputStreamZarrayB4 != null)
      val zarrayB04 = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarrayB4), classOf[java.util.Map[_, _]])
      assertTrue(zarrayB04.containsKey("shape"))
      assertEquals(java.util.Arrays.asList(1024, 2048), zarrayB04.get("shape"))
      assertTrue(zarrayB04.containsKey("chunks"))
      assertEquals(java.util.Arrays.asList(256, 256), zarrayB04.get("chunks"))

      assertNull(store.getInputStream("B04/.zgroup"))

      val inputStreamX = store.getInputStream("x/.zattrs")
      assertTrue(inputStreamX != null)
      val attrX = ZarrUtils.fromJson(new InputStreamReader(inputStreamX), classOf[java.util.Map[_, _]])
      assertTrue(attrX.containsKey("_ARRAY_DIMENSIONS"))
      val dimX = attrX.get("_ARRAY_DIMENSIONS")
      assertTrue(dimX.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(1, dimX.asInstanceOf[java.util.ArrayList[String]].size())

      val inputStreamY = store.getInputStream("y/.zattrs")
      assertTrue(inputStreamY != null)
      val attrY = ZarrUtils.fromJson(new InputStreamReader(inputStreamY), classOf[java.util.Map[_, _]])
      assertTrue(attrY.containsKey("_ARRAY_DIMENSIONS"))
      val dimY = attrY.get("_ARRAY_DIMENSIONS")
      assertTrue(dimY.isInstanceOf[java.util.ArrayList[String]])
      assertEquals(1, dimY.asInstanceOf[java.util.ArrayList[String]].size())

      val inputStreamZgroup = store.getInputStream(".zgroup")
      assertTrue(inputStreamZgroup!=null)
      val zgroup = ZarrUtils.fromJson(new InputStreamReader(inputStreamZgroup), classOf[java.util.Map[_, _]])
      assertTrue(zgroup.containsKey("zarr_format"))
      assertEquals(2,zgroup.get("zarr_format"))

      val inputStreamZmetadata = store.getInputStream(".zmetadata")
      assertTrue(inputStreamZmetadata!=null)
      val zmetadata = ZarrUtils.fromJson(new InputStreamReader(inputStreamZmetadata), classOf[java.util.Map[String, java.util.Map[String,_]]])
      assertTrue(zmetadata.containsKey("metadata"))
      val metadata = zmetadata.get("metadata")
      assertEquals(metadata.size(),11)
      assertTrue(metadata.containsKey(".zgroup"))
      assertTrue(metadata.containsKey("B01/.zarray"))
      assertTrue(metadata.containsKey("B01/.zattrs"))
      assertFalse(metadata.containsKey("B01/.zgroup"))
      assertTrue(metadata.containsKey("B02/.zarray"))
      assertTrue(metadata.containsKey("B02/.zattrs"))
      assertFalse(metadata.containsKey("B02/.zgroup"))
      assertTrue(metadata.containsKey("B04/.zarray"))
      assertTrue(metadata.containsKey("B04/.zattrs"))
      assertFalse(metadata.containsKey("B04/.zgroup"))
      assertTrue(metadata.containsKey("x/.zarray"))
      assertTrue(metadata.containsKey("x/.zattrs"))
      assertTrue(metadata.containsKey("y/.zarray"))
      assertTrue(metadata.containsKey("y/.zattrs"))
    }
    val intImage = LayerFixtures.createTextImage( layoutCols*256, layoutRows*256)
    val imageTile = BitArrayTile(Array.concat(Array.fill[Byte](layoutCols*layoutRows*4096){0},Array.fill[Byte](layoutCols*layoutRows*4096){1}),layoutCols*256, layoutRows*256)
    testInput(imageTile,"bitOut")
    val imageTile0 = ByteArrayTile(intImage,layoutCols*256, layoutRows*256)
    testInput(imageTile0,"byteOut")
    val imageTile1 = UByteArrayTile(intImage,layoutCols*256, layoutRows*256)
    testInput(imageTile1,"uByteOut")
    val imageTile2 = FloatArrayTile(intImage.map(_.toFloat),layoutCols*256, layoutRows*256)
    testInput(imageTile2,"floutOut")
    val imageTile3 = ShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)
    testInput(imageTile3,"shortOut")
    val imageTile4 = UShortArrayTile(intImage.map(_.toShort),layoutCols*256, layoutRows*256)
    testInput(imageTile4,"uShortOut")
    val imageTile5 = DoubleArrayTile(intImage.map(_.toDouble),layoutCols*256, layoutRows*256)
    testInput(imageTile5,"doubleOut")
    val imageTile6 = IntArrayTile(intImage.map(_.toInt),layoutCols*256, layoutRows*256)
    testInput(imageTile6,"intOut")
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

    // metadata
    val store = new FileSystemStore(filename, null)
    val inputStreamZarray = store.getInputStream(filePrefix + "/.zarray")
    assertTrue(inputStreamZarray != null)
    val zarray = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarray), classOf[java.util.Map[_, _]])
    assertEquals(">f4", zarray.get("dtype"))
    assertEquals(java.util.Arrays.asList(rows, cols), zarray.get("shape"))
    assertEquals(java.util.Arrays.asList(tileSize, tileSize), zarray.get("chunks"))

    // read back with jzarr
    val zarrArray = ZarrArray.open((tempDir / (filePrefix + ".zarr") / filePrefix).toString())
    assertArrayEquals(Array(rows, cols), zarrArray.getShape)
    val jzarrValues = zarrArray.read().asInstanceOf[Array[Float]]
    assertEquals(values.length, jzarrValues.length)
    assertTrue(jzarrValues.forall(v => v >= 0f && v < 1f), "jzarr: values outside [0, 1)")
    assertArrayEquals(values, jzarrValues, 1e-6f)
  }

  @Test
  def testWriteSpaceTime(@TempDir tempDir:Path):Unit ={
    val date1 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val extentTAP3857 = Extent(564389 - 10, 6659413 - 10, 565503 + 10, 6660301 + 10)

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
        val filename = (tempDir / (pixeltype.toString+"out.zarr")).toString()
        val zarrOptions = new ZarrOptions
        zarr.ZarrWriter.saveZarr(dataCubeContextRDD, filename, zarrOptions)

        val store = new FileSystemStore(filename, null)
        val inputStream = store.getInputStream(pixeltype.toString+"out/.zattrs")
        assertTrue(inputStream != null)
        val attr = ZarrUtils.fromJson(new InputStreamReader(inputStream), classOf[java.util.Map[_, _]])
        assertTrue(attr.containsKey("_ARRAY_DIMENSIONS"))
        val dim = attr.get("_ARRAY_DIMENSIONS")
        assertTrue(dim.isInstanceOf[java.util.ArrayList[String]])
        assertEquals(3, dim.asInstanceOf[java.util.ArrayList[String]].size())
        assertTrue(dim.asInstanceOf[java.util.ArrayList[String]].contains("x"))
        assertTrue(dim.asInstanceOf[java.util.ArrayList[String]].contains("y"))
        assertTrue(dim.asInstanceOf[java.util.ArrayList[String]].contains("time"))
        assertTrue(attr.containsKey("_CRS"))
        val crs = attr.get("_CRS")
        assertTrue(crs.isInstanceOf[java.util.Map[_, _]])
        assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("wkt"))
        assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("code"))
        assertEquals("EPSG:3857", crs.asInstanceOf[java.util.Map[_, _]].get("code"))
        assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("proj:shape"))
        val shape = crs.asInstanceOf[java.util.Map[_, _]].get("proj:shape")
        assertEquals(java.util.Arrays.asList(256, 256), shape)
        assertTrue(crs.asInstanceOf[java.util.Map[_, _]].containsKey("proj:bbox"))
        val bbox = crs.asInstanceOf[java.util.Map[_, _]].get("proj:bbox")
        val expectedBbox = java.util.Arrays.asList(extentTAP3857.xmin, extentTAP3857.ymin, extentTAP3857.xmax, extentTAP3857.ymax)
        assertEquals(expectedBbox, bbox)

        assertTrue(attr.containsKey("extent"))
        val extent = attr.get("extent")
        assertTrue(extent.isInstanceOf[java.util.Map[_, _]])
        assertTrue(extent.asInstanceOf[java.util.Map[_, _]].containsKey("spatial"))
        assertTrue(extent.asInstanceOf[java.util.Map[_, _]].containsKey("temporal"))


        val inputStreamX = store.getInputStream("x/.zattrs")
        assertTrue(inputStreamX != null)
        val attrX = ZarrUtils.fromJson(new InputStreamReader(inputStreamX), classOf[java.util.Map[_, _]])
        assertTrue(attrX.containsKey("_ARRAY_DIMENSIONS"))
        val dimX = attrX.get("_ARRAY_DIMENSIONS")
        assertTrue(dimX.isInstanceOf[java.util.ArrayList[String]])
        assertEquals(1, dimX.asInstanceOf[java.util.ArrayList[String]].size())

        val inputStreamY = store.getInputStream("y/.zattrs")
        assertTrue(inputStreamY != null)
        val attrY = ZarrUtils.fromJson(new InputStreamReader(inputStreamY), classOf[java.util.Map[_, _]])
        assertTrue(attrY.containsKey("_ARRAY_DIMENSIONS"))
        val dimY = attrY.get("_ARRAY_DIMENSIONS")
        assertTrue(dimY.isInstanceOf[java.util.ArrayList[String]])
        assertEquals(1, dimY.asInstanceOf[java.util.ArrayList[String]].size())

        val inputStreamTime = store.getInputStream("time/.zattrs")
        assertTrue(inputStreamTime != null)
        val attrTime = ZarrUtils.fromJson(new InputStreamReader(inputStreamTime), classOf[java.util.Map[_, _]])
        assertTrue(attrTime.containsKey("_ARRAY_DIMENSIONS"))
        val dimTime = attrTime.get("_ARRAY_DIMENSIONS")
        assertTrue(dimTime.isInstanceOf[java.util.ArrayList[String]])
        assertEquals(1, dimTime.asInstanceOf[java.util.ArrayList[String]].size())

        val inputStreamZarray = store.getInputStream(pixeltype.toString+"out/.zarray")
        assertTrue(inputStreamZarray != null)
        val zarray = ZarrUtils.fromJson(new InputStreamReader(inputStreamZarray), classOf[java.util.Map[_, _]])
        assertTrue(zarray.containsKey("shape"))
        assertEquals(java.util.Arrays.asList(2, 256, 256), zarray.get("shape"))
        assertTrue(zarray.containsKey("chunks"))

        val inputStreamZmetadata = store.getInputStream(".zmetadata")
        assertTrue(inputStreamZmetadata!=null)
        val zmetadata = ZarrUtils.fromJson(new InputStreamReader(inputStreamZmetadata), classOf[java.util.Map[String, java.util.Map[String,_]]])
        assertTrue(zmetadata.containsKey("metadata"))
        val metadata = zmetadata.get("metadata")
        assertEquals(9,metadata.size())
        assertTrue(metadata.containsKey(".zgroup"))
        assertTrue(metadata.containsKey(pixeltype.toString+"out/.zarray"))
        assertTrue(metadata.containsKey(pixeltype.toString+"out/.zattrs"))
        assertFalse(metadata.containsKey(pixeltype.toString+"out/.zgroup"))
        assertTrue(metadata.containsKey("x/.zarray"))
        assertTrue(metadata.containsKey("x/.zattrs"))
        assertTrue(metadata.containsKey("y/.zarray"))
        assertTrue(metadata.containsKey("y/.zattrs"))
        assertTrue(metadata.containsKey("time/.zarray"))
        assertTrue(metadata.containsKey("time/.zattrs"))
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

    val data = ZarrArray.open(Paths.get(filename, "cropOut"))
    assertEquals(java.util.Arrays.asList(height, width), java.util.Arrays.stream(data.getShape).boxed().collect(java.util.stream.Collectors.toList()))
    val x = ZarrArray.open(Paths.get(filename, "x")).read().asInstanceOf[Array[Double]]
    val y = ZarrArray.open(Paths.get(filename, "y")).read().asInstanceOf[Array[Double]]
    assertEquals(width, x.length)
    assertEquals(height, y.length)
    assertEquals(crop.xmin + cw / 2, x.head, cw * 1e-6)
    assertEquals(crop.ymax - ch / 2, y.head, ch * 1e-6)

    val pixels = data.read().asInstanceOf[Array[Int]]
    assertEquals(values(rowOff * cols + colOff), pixels(0))
    assertEquals(values((rowOff + height - 1) * cols + colOff + width - 1), pixels(pixels.length - 1))

    val attr = ZarrUtils.fromJson(new InputStreamReader(new FileSystemStore(filename, null).getInputStream("cropOut/.zattrs")), classOf[java.util.Map[_, _]])
    val crs = attr.get("_CRS").asInstanceOf[java.util.Map[_, _]]
    assertEquals(java.util.Arrays.asList(height, width), crs.get("proj:shape"))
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

    val time = ZarrArray.open(Paths.get(filename, "time")).read().asInstanceOf[Array[Long]]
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

  private def shardOf(full: MultibandTileLayerRDD[SpaceTimeKey], plan: ZarrShardPlan, shard: ShardInfo, shardLocalLayout: Boolean): MultibandTileLayerRDD[SpaceTimeKey] = {
    val bounds = shard.chunkBounds
    val layout = full.metadata.layout
    val tileWidth = plan.tileCols * plan.cellWidth
    val tileHeight = plan.tileRows * plan.cellHeight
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

  private def readJson(file: Path): java.util.Map[_, _] =
    ZarrUtils.fromJson(new InputStreamReader(Files.newInputStream(file)), classOf[java.util.Map[_, _]])

  private def writeSharded(full: MultibandTileLayerRDD[SpaceTimeKey], path: String, plan: ZarrShardPlan, shardLocalLayout: Boolean, options: () => ZarrOptions = () => new ZarrOptions): Seq[ZarrShardResult] = {
    var leader: Option[ZarrShardResult] = None
    val results = plan.shards.asScala.map { shard =>
      val zarrOptions = options()
      zarrOptions.setShard(plan, shard)
      leader.foreach(zarrOptions.setReference)
      val result = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, shard, shardLocalLayout), path, zarrOptions)
      if (leader.isEmpty && result.metadataWritten) leader = Some(result)
      result
    }.toSeq
    zarr.ZarrWriter.finalizeZarr(path, leader.get)
    results
  }

  @Test
  def testPlanShards(): Unit = {
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(0, 0, 640, 640), CRS.fromEpsgCode(32631), dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"))), cols = 320, rows = 320)
    // 5x5 chunks of 64 pixels
    val plan = zarr.ZarrWriter.planShards(full.metadata, null, 128)
    assertTrue(plan.aligned)
    assertEquals(32631, plan.epsg)
    assertEquals(320, plan.rows)
    assertEquals(320, plan.cols)
    assertEquals(9, plan.shardCount)
    assertEquals(Extent(0, 0, 640, 640), plan.outputExtent)

    val shards = plan.shards.asScala
    assertEquals(GridBounds(0, 0, 1, 1), shards.head.chunkBounds)
    assertEquals(Extent(0, 384, 256, 640), shards.head.extent)
    // border shards only have the remaining chunk
    assertEquals(GridBounds(4, 4, 4, 4), shards.last.chunkBounds)
    assertEquals(Extent(512, 0, 640, 128), shards.last.extent)
    // all chunks belong to exactly one shard
    val chunks = shards.flatMap(s => for (c <- s.chunkBounds.colMin to s.chunkBounds.colMax; r <- s.chunkBounds.rowMin to s.chunkBounds.rowMax) yield (c, r))
    assertEquals(25, chunks.distinct.size)
    assertEquals(25, chunks.size)

    assertThrows(classOf[IllegalArgumentException], () => zarr.ZarrWriter.planShards(full.metadata, null, 100))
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
      val plan = zarr.ZarrWriter.planShards(full.metadata, cropBounds, shardSize)
      assertTrue(plan.aligned)
      val cachedBefore = ZarrWriterTest.sc.getPersistentRDDs.keySet
      val results = writeSharded(full, shardedFile, plan, shardLocalLayout)
      assertEquals(1, results.count(_.metadataWritten))
      assertEquals(expectedChunks * dates.size, results.map(_.chunksWritten).sum)
      assertTrue(ZarrWriterTest.sc.getPersistentRDDs.keySet.subsetOf(cachedBefore), "shards must not leave cached RDDs behind")

      val singlePath = Paths.get(singleFile)
      val shardedPath = Paths.get(shardedFile)
      assertEquals(relativeFiles(singlePath), relativeFiles(shardedPath))
      for (file <- relativeFiles(singlePath)) {
        if (file.split("/").last.startsWith(".z")) {
          assertEquals(readJson(singlePath.resolve(file)), readJson(shardedPath.resolve(file)), s"$file differs")
        } else {
          assertArrayEquals(Files.readAllBytes(singlePath.resolve(file)), Files.readAllBytes(shardedPath.resolve(file)), s"$file differs")
        }
      }

      val single = ZarrArray.open(Paths.get(singleFile, name))
      val sharded = ZarrArray.open(Paths.get(shardedFile, name))
      assertArrayEquals(single.getShape, sharded.getShape)
      assertArrayEquals(single.read().asInstanceOf[Array[Float]], sharded.read().asInstanceOf[Array[Float]], 0f)
    }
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
    val plan = zarr.ZarrWriter.planShards(tileLayerRDD.metadata, null, 128)
    assertEquals(2, plan.shardCount)
    var leader: Option[ZarrShardResult] = None
    for (shard <- plan.shards.asScala) {
      val options = zarrOptions()
      options.setShard(plan, shard)
      leader.foreach(options.setReference)
      val bounds = shard.chunkBounds
      val inShard = tileLayerRDD.filter { case (k, _) => bounds.contains(k.col, k.row) }
      val result = zarr.ZarrWriter.saveZarrShardSpatial(ContextRDD(inShard, tileLayerRDD.metadata), shardedFile, options)
      assertEquals(4L, result.chunksWritten)
      if (leader.isEmpty) leader = Some(result)
    }
    zarr.ZarrWriter.finalizeZarr(shardedFile, leader.get)

    val singlePath = Paths.get(singleFile)
    val shardedPath = Paths.get(shardedFile)
    assertEquals(relativeFiles(singlePath), relativeFiles(shardedPath))
    for (file <- relativeFiles(singlePath) if !file.split("/").last.startsWith(".z")) {
      assertArrayEquals(Files.readAllBytes(singlePath.resolve(file)), Files.readAllBytes(shardedPath.resolve(file)), s"$file differs")
    }
  }

  @Test
  def testEmptyShardDoesNotInitialise(@TempDir tempDir: Path): Unit = {
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, Extent(564389, 6659413, 565503, 6660301), CRS.fromName("EPSG:3857"), dates = Some(List(ZonedDateTime.parse("1990-01-02T00:00:00Z"))))
    val plan = zarr.ZarrWriter.planShards(full.metadata, null, 128)
    val filename = (tempDir / "empty.zarr").toString()
    val options = new ZarrOptions
    options.setShard(plan, plan.shards.get(0))
    val none = ContextRDD(full.filter(_ => false), full.metadata)
    val result = zarr.ZarrWriter.saveZarrShard(none, filename, options)
    assertTrue(result.isEmpty)
    assertFalse(result.metadataWritten)
    assertFalse(Files.exists(Paths.get(filename)))
  }

  @Test
  def testShardsAreValidatedAgainstTheInitialisingShard(@TempDir tempDir: Path): Unit = {
    val dates = List(ZonedDateTime.parse("1990-01-02T00:00:00Z"), ZonedDateTime.parse("1990-01-04T00:00:00Z"))
    val extent = Extent(564389, 6659413, 564389 + 256, 6659413 + 256)
    val full = LayerFixtures.randomNoiseLayer(PixelType.Float, extent, CRS.fromName("EPSG:3857"), dates = Some(dates))
    val plan = zarr.ZarrWriter.planShards(full.metadata, null, 128)
    val filename = (tempDir / "validated.zarr").toString()

    val first = new ZarrOptions
    first.setShard(plan, plan.shards.get(0))
    val leader = zarr.ZarrWriter.saveZarrShard(shardOf(full, plan, plan.shards.get(0), shardLocalLayout = false), filename, first)
    assertTrue(leader.metadataWritten)
    assertEquals(2, leader.timeAxis.length)

    // another data type
    val other = LayerFixtures.randomNoiseLayer(PixelType.Short, extent, CRS.fromName("EPSG:3857"), dates = Some(dates))
    val wrongType = new ZarrOptions
    wrongType.setShard(plan, plan.shards.get(1))
    wrongType.setReference(leader)
    assertThrows(classOf[IllegalStateException], () => zarr.ZarrWriter.saveZarrShard(shardOf(other, plan, plan.shards.get(1), shardLocalLayout = false), filename, wrongType))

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

    val plan = zarr.ZarrWriter.planShards(full.metadata, bbox, shardSize)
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
      if (leader.isEmpty && result.metadataWritten) leader = Some(result)
    }
    zarr.ZarrWriter.finalizeZarr(shardedFile, leader.get)

    val singlePath = Paths.get(singleFile)
    val shardedPath = Paths.get(shardedFile)
    assertEquals(relativeFiles(singlePath), relativeFiles(shardedPath))
    for (file <- relativeFiles(singlePath)) {
      if (file.split("/").last.startsWith(".z")) {
        assertEquals(readJson(singlePath.resolve(file)), readJson(shardedPath.resolve(file)), s"$file differs")
      } else {
        assertArrayEquals(Files.readAllBytes(singlePath.resolve(file)), Files.readAllBytes(shardedPath.resolve(file)), s"$file differs")
      }
    }
  }
}
