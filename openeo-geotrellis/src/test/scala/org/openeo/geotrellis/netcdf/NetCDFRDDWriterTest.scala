package org.openeo.geotrellis.netcdf

import cats.data.NonEmptyList
import com.azavea.gdal.GDALWarp
import geotrellis.layer.{SpaceTimeKey, SpatialKey}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.gdal.GDALRasterSource
import geotrellis.raster.testkit.RasterMatchers
import geotrellis.raster.{ArrayTile, ByteCellType, CellType, DoubleCellType, DoubleConstantNoDataCellType, DoubleUserDefinedNoDataCellType, FloatCellType, IntArrayTile, IntCellType, MultibandTile, Raster, RasterExtent, ShortCellType, Tile, TileLayout, UByteCellType, UShortCellType, UShortUserDefinedNoDataCellType, isData}
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.testkit.TileLayerRDDBuilders
import geotrellis.spark.util.SparkUtils
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD}
import geotrellis.vector.io.json.GeoJson
import geotrellis.vector.{ProjectedExtent, _}
import org.apache.spark.SparkContext
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.{AfterAll, BeforeAll, Disabled, Test}
import org.openeo.geotrellis.stac.{Asset, Item}
import org.openeo.geotrellis.{LayerFixtures, ProjectedPolygons, TemporalResolution}
import org.openeo.geotrelliscommon.{ByKeyPartitioner, DataCubeParameters, SparseSpaceTimePartitioner}
import org.slf4j.LoggerFactory
import ucar.ma2.DataType
import ucar.nc2.dataset.NetcdfDatasets

import java.nio.file.Path
import java.time.LocalTime.MIDNIGHT
import java.time.ZoneOffset.UTC
import java.time.{LocalDate, ZonedDateTime}
import java.util
import scala.io.Source
import scala.jdk.CollectionConverters._


object NetCDFRDDWriterTest {
  private var sc: SparkContext = _

  private val logger = LoggerFactory.getLogger(NetCDFRDDWriterTest.getClass)

  @BeforeAll
  def setupSpark(): Unit = {
    // originally geotrellis.spark.util.SparkUtils.createLocalSparkContext
    val conf = SparkUtils.createSparkConf
      .setMaster("local[1]")
      .setAppName(NetCDFRDDWriterTest.getClass.getName)
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      // .set("spark.kryo.registrationRequired", "true") // this requires e.g. RasterSource to be registered too
      .set("spark.kryo.registrator", Seq(
        classOf[geotrellis.spark.store.kryo.KryoRegistrator].getName,
        classOf[org.openeo.geotrellis.png.KryoRegistrator].getName) mkString ","
      )

    sc = SparkContext.getOrCreate(conf)
  }

  @AfterAll
  def tearDown(): Unit = try {
    GDALWarp.deinit()
  } catch {
    // triggers error when running locally
    case e: Throwable => logger.error("Ignoring deinit error: " + e.toString)
  }
}

class NetCDFRDDWriterTest extends RasterMatchers {

  import org.openeo.geotrellis.netcdf.NetCDFRDDWriterTest._

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasMTDAData")
  @Test
  def testWriteSamples(@TempDir temporaryFolder: Path): Unit = {
    val date = ZonedDateTime.of(LocalDate.of(2020, 4, 5), MIDNIGHT, UTC)
    val utm31 = CRS.fromEpsgCode(32631)
    val geometriesPath = getClass.getResource("/org/openeo/geotrellis/minimallyOverlappingGeometryCollection.json").getPath
    val polygons = ProjectedPolygons.fromVectorFile(geometriesPath)

    val extent = polygons.polygons.toIndexedSeq.extent
    val bbox = ProjectedExtent(ProjectedExtent(extent, LatLng).reproject(utm31), utm31)
    val polygonsUTM31 = ProjectedPolygons.reproject(polygons, 32631)


    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"
    dcParams.tileSize = 64

    val layer = LayerFixtures.testLayerProvider(NonEmptyList.of("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M", "SCENECLASSIFICATION_20M"), "org/openeo/geotrellis/testWriteSamples_features.json").readMultibandTileLayer(from = date, to = date.plusDays(20), bbox, polygonsUTM31.polygons, utm31, 14, sc = sc, Some(dcParams))
    val partitioner = layer.partitioner.get
    assert(partitioner.isInstanceOf[SpacePartitioner[_]])
    val index: PartitionerIndex[SpaceTimeKey] = partitioner.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
    assert(index.isInstanceOf[SparseSpaceTimePartitioner])
    assert(layer.metadata.tileCols == 64)

    val sampleNames = polygons.polygons.indices.map(_.toString)
    val sampleNameList = new util.ArrayList[String]()
    sampleNames.foreach(sampleNameList.add)

    val targetDir = temporaryFolder.toString
    val formatOptions = new NetCDFOptions
    formatOptions.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M", "SCENECLASSIFICATION_20M")))

    val items = NetCDFRDDWriter.saveSamples(layer, targetDir, polygonsUTM31, sampleNameList, formatOptions, Some("prefixTest"))

    val assets = allAssets(items)

    for (asset <- assets) {
      assertEquals("int16", asset.dataType)
      assertEquals(32767, asset.nodata.shortValue())
    }

    val sampleFilenames: util.List[String] = assetFileNames(items)

    val expectedPaths = util.Arrays.asList(s"$targetDir/prefixTest_0.nc", s"$targetDir/prefixTest_1.nc")

    assertEquals(expectedPaths, sampleFilenames)

    // note: tests first geometry only
    val bandName = "TOC-B04_10M"
    val rasterSource = GDALRasterSource(s"""NETCDF:"${expectedPaths.get(0)}":$bandName""")
    val Some(multiBandRaster) = rasterSource.read()
    val raster = multiBandRaster.mapTile(_.band(0)) // first timestamp

    val geometry = {
      val in = Source.fromFile(geometriesPath)
      try GeoJson.parse[GeometryCollection](in.mkString).getGeometryN(0)
      finally in.close()
    }

    // TODO: raster extent should be the same as the extent of the input geometries

    def rasterValueAt(point: Point): Int = {
      val reprojectedPoint = point.reproject(LatLng, rasterSource.crs)
      val (col, row) = raster.rasterExtent.mapToGrid(reprojectedPoint)
      raster.tile.get(col, row)
    }

    // pixels within input geometries should carry data
    val pointWithinGeometry = geometry.getCentroid
    assertTrue(isData(rasterValueAt(pointWithinGeometry)))

    val pointOutsideOfGeometry = {
      val point = Point(3.251151, 50.977251)
      // sanity checks
      assertTrue(geometry.extent contains point)
      assertFalse(geometry.union() contains point)
      point
    }

    assertFalse(isData(rasterValueAt(pointOutsideOfGeometry)))
  }

  @Test
  def testWriteSamplesItems(): Unit = {
    val polygon0 = MultiPolygon(
      Polygon(
        (-180.0, -90.0),
        (-180.0, 90.0),
        (180.0, 90.0),
        (180.0, -90.0),
        (-180.0, -90.0),
      ),
    )

    def testStatistics(arrayTile: ArrayTile, expectedStatistics: util.HashMap[String, Any] = null, polygon: Geometry = polygon0, expectedShape: Array[Int] = Array(512, 512), addStatistics: Boolean = true, retainTiles:Boolean = true): Unit = {
      val layer = LayerFixtures.aSpacetimeTileLayerRddArrayTile(arrayTile, 2, 2, nbDates = 5)
      val polygons = ProjectedPolygons(polygon, CRS.fromEpsgCode(4326))
      val sampleNames = polygons.polygons.indices.map(_.toString)
      val formatOptions = new NetCDFOptions
      formatOptions.setBandNames(new util.ArrayList(util.Arrays.asList("B04", "B03", "B02")))
      formatOptions.setAddBandStatistics(addStatistics)
      formatOptions.setRetainNoDataTiles(retainTiles)

      val samples = NetCDFRDDWriter.saveSamples(
        layer,
        "/tmp",
        polygons = polygons,
        sampleNames = new util.ArrayList(sampleNames.asJava),
        options = formatOptions,
        filenamePrefix = Some("prefixTest"),
      )

      assertEquals(1, samples.size())
      val sample = samples.get(0)
      val assets = sample.assets
      assertEquals(1, assets.size())
      val metadata = assets.get("openEO").toStacMap(sample.projectedExtent)
      assertEquals(LatLng.epsgCode.get, metadata.get("proj:epsg"))
      assertArrayEquals(expectedShape, metadata.get("proj:shape").asInstanceOf[Array[Int]])
      val bbox = polygon.extent match {
        case extent => Array(extent.xmin, extent.ymin, extent.xmax, extent.ymax)
      }
      assertArrayEquals(bbox, metadata.get("proj:bbox").asInstanceOf[Array[Double]], 0.01)
      val bands = metadata.get("bands").asInstanceOf[java.util.ArrayList[java.util.HashMap[String, Any]]]
      assertEquals(3, bands.size())
      bands.forEach(band => {
        assertTrue(band.containsKey("name"))
        assertEquals(addStatistics, band.containsKey("statistics"))
        val statistics = band.getOrDefault("statistics", null).asInstanceOf[util.HashMap[String, Number]]
        assertEquals(expectedStatistics, statistics)
      })
    }

    val polygon1 = MultiPolygon(
      Polygon(
        (-18.0, 30.0),
        (-18.0, 60.0),
        (18.0, 60.0),
        (18.0, 30.0),
        (-18.0, 30.0),
      ),
    )
    val arrayDim = 512
    Seq(true,false).foreach { retainTiles =>
      val arrayTile0 = IntArrayTile(Array.fill(arrayDim * arrayDim / 4)(0) ++ Array.fill(arrayDim * arrayDim / 2)(30) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim, noDataValue = 256)
      testStatistics(arrayTile = arrayTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 75, "minimum", 0.0, "maximum", 30.0, "mean", 20.0, "stddev", 14.142135623730951)), retainTiles = retainTiles)
      val arrayTile1 = IntArrayTile(Array.fill(arrayDim * arrayDim)(256), arrayDim, arrayDim, noDataValue = 256)
      val imageTile1 = arrayTile1.convert(DoubleConstantNoDataCellType).mutable
      testStatistics(arrayTile = imageTile1, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)))
      val arrayTile2 = IntArrayTile(Array.fill(arrayDim * arrayDim / 2)(256) ++ Array.fill(arrayDim * arrayDim / 8)(30) ++ Array.fill(arrayDim * arrayDim / 8)(10) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim, noDataValue = 256)
      testStatistics(arrayTile = arrayTile2, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 25, "minimum", 10.0, "maximum", 30.0, "mean", 20.0, "stddev", 10)), retainTiles = retainTiles)
      testStatistics(arrayTile = arrayTile0, addStatistics = false, retainTiles = retainTiles)
      testStatistics(arrayTile = arrayTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 0.0, "maximum", 30.0, "mean", 15.0, "stddev", 15.0)), polygon = polygon1, expectedShape = Array(86, 52), retainTiles = retainTiles)
      testStatistics(arrayTile = arrayTile2, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)), polygon = polygon1, expectedShape = Array(86, 52), retainTiles = retainTiles)
    }
  }

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasMTDAData")
  @Test
  def testWriteSamplesWithGlobalBoundsBuffer(@TempDir temporaryFolder: Path): Unit = {
    val utm30 = CRS.fromEpsgCode(32630)

    // Use recent year, as the tested Sentinel 2 collection ony keeps track of 2 years.
    val year = LocalDate.now().getYear - 1
    val startDate = ZonedDateTime.of(LocalDate.of(year, 7, 1), MIDNIGHT, UTC)
    val endDate = ZonedDateTime.of(LocalDate.of(year, 7, 15), MIDNIGHT, UTC)

    val polygon1 = new Extent(-0.6, 60.0, -0.597, 60.003).toPolygon()
    val polygon2 = new Extent(-0.6, 61.0, -0.597, 61.003).toPolygon()
    val polygon3 = new Extent(-0.6, 62.0, -0.597, 62.003).toPolygon()

    val polygon1_nativecrs = polygon1.reproject(CRS.fromEpsgCode(4326), utm30)
    val polygon2_nativecrs = polygon2.reproject(CRS.fromEpsgCode(4326), utm30)
    val polygon3_nativecrs = polygon3.reproject(CRS.fromEpsgCode(4326), utm30)
    val polySeq = List(MultiPolygon(polygon1_nativecrs), MultiPolygon(polygon2_nativecrs), MultiPolygon(polygon3_nativecrs)).toArray
    val polygons = ProjectedPolygons(polySeq, CRS.fromEpsgCode(32630))

    val extent = polygons.polygons.toIndexedSeq.extent
    val bbox = ProjectedExtent(extent, utm30)

    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"
    dcParams.tileSize = 256
    dcParams.setPartitionerIndexReduction(8)
    dcParams.setPartitionerTemporalResolution("ByDay")
    dcParams.setGlobalExtent(-0.6, 60.0, -0.597, 62.003, "EPSG:4326")
    val zoom = 0
    val layer = LayerFixtures.testLayerProvider(NonEmptyList.of("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M", "SCENECLASSIFICATION_20M"), "org/openeo/geotrellis/testWriteSamplesWithGlobalBoundsBuffer_features.json").readMultibandTileLayer(from = startDate, to = endDate, bbox, polygons.polygons, utm30, zoom, sc = sc, Some(dcParams))

    val sampleNames = polygons.polygons.indices.map(_.toString)
    val sampleNameList = new util.ArrayList[String]()
    sampleNames.foreach(sampleNameList.add)
    val bandNames = new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M", "SCENECLASSIFICATION_20M"))

    val targetDir = temporaryFolder.toString

    val formatOptions = new NetCDFOptions
    formatOptions.setBandNames(bandNames)

    val items = NetCDFRDDWriter.saveSamples(layer, targetDir, polygons, sampleNameList, formatOptions, None)
    val sampleFilenames: util.List[String] = assetFileNames(items)

    val raster1: Raster[MultibandTile] = GDALRasterSource(s"""NETCDF:${sampleFilenames.get(0)}:TOC-B04_10M""").read().get
    val raster2: Raster[MultibandTile] = GDALRasterSource(s"""NETCDF:${sampleFilenames.get(1)}:TOC-B04_10M""").read().get

    // Compare raster extents.
    //assert(raster1.extent.width == 2560.0)
    //assert(raster1.extent.height == 2 * 2560.0)
    //assert(raster2.extent.width == 2560.0)
    //assert(raster2.extent.height == 2560.0)
    val bands = raster1.tile.bands.filter(!_.isNoDataTile)
    assert(bands.size >= 3) // There should be at least 3 dates

    for (band <- bands) {
      // Ensure there is data within the polygon on this observation.
      assert(band.mask(raster1.extent, polygon1_nativecrs).toArray().exists(p => p != -2147483648))
    }
  }

  @Test
  def testKeyPartitioner(): Unit = {
    val splits = (0 to 30).map(_.toString).toArray
    val p = new ByKeyPartitioner(splits)
    assertEquals(0, p.getPartition("0"))
    assertEquals(1, p.getPartition("1"))
    assertEquals(2, p.getPartition("2"))
    assertEquals(3, p.getPartition("3"))
    assertEquals(4, p.getPartition("4"))
    assertEquals(20, p.getPartition("20"))
    assertEquals(30, p.getPartition("30"))
    assertEquals(-1, p.getPartition("missing"))
    val repeated = new ByKeyPartitioner(splits ++ Array("1", "0"))
    assertEquals(1, repeated.getPartition("1"))
    assertEquals(33, repeated.numPartitions)
  }

  @Test
  def testWriteSamplesSpatial(): Unit = {
    val utm31 = CRS.fromEpsgCode(32631)
    val polygons = ProjectedPolygons.fromVectorFile(getClass.getResource("/org/openeo/geotrellis/minimallyOverlappingGeometryCollection.json").getPath)

    val extent = polygons.polygons.toIndexedSeq.extent
    val bbox = ProjectedExtent(ProjectedExtent(extent, LatLng).reproject(utm31), utm31)
    val polygonsUTM31 = ProjectedPolygons.reproject(polygons, 32631)


    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"

    val (_, layer: MultibandTileLayerRDD[SpatialKey]) = LayerFixtures.createLayerWithGaps(20, 10)

    val localLayer = ContextRDD(layer, layer.metadata.copy(extent = bbox.extent, crs = bbox.crs, layout = layer.metadata.layout.copy(extent = bbox.extent)))

    val sampleNames = polygons.polygons.indices.map(_.toString)
    val sampleNameList = new util.ArrayList[String]()
    sampleNames.foreach(sampleNameList.add)

    val formatOptions = new NetCDFOptions
    formatOptions.setBandNames(new util.ArrayList(util.Arrays.asList("B04", "B03", "B02")))

    val samples = NetCDFRDDWriter.saveSamplesSpatial(
        localLayer,
        "/tmp",
        polygonsUTM31,
        sampleNameList,
        formatOptions,
        Some("prefixTest"),
      ).stream()
      .flatMap { item =>
        item.assets.values().stream().map[(String, Extent, String, Number)] { asset =>
          (asset.href, item.bbox, asset.dataType, asset.nodata)
        }
      }
      .collect(util.stream.Collectors.toSet())

    val expectedSamples = Set(
      ("/tmp/prefixTest_0.nc", polygonsUTM31.polygons(0).extent, "int8", -128),
      ("/tmp/prefixTest_1.nc", polygonsUTM31.polygons(1).extent, "int8", -128),
    )

    assertEquals(expectedSamples.asJava, samples)
  }

  @Test
  def testWriteSamplesSpatialItems(): Unit = {
    val polygon0 = MultiPolygon(
      Polygon(
        (-180.0, -90.0),
        (-180.0, 90.0),
        (180.0, 90.0),
        (180.0, -90.0),
        (-180.0, -90.0),
      ),
    )
    val extentWorld = Extent(-180.0, -90.0, 180.0, 90.0)

    def testStatistics(imageTile: Tile, expectedStatistics: util.HashMap[String, Any] = null, polygon: Geometry = polygon0, expectedShape: Array[Int] = Array(512, 512), addStatistics: Boolean = true): Unit = {
      val polygons = ProjectedPolygons(polygon, CRS.fromEpsgCode(4326))
      val sampleNames = polygons.polygons.indices.map(_.toString)
      val layer = TileLayerRDDBuilders.createMultibandTileLayerRDD(SparkContext.getOrCreate(), Raster(MultibandTile(imageTile, imageTile, imageTile), extentWorld), TileLayout(imageTile.cols / 256, imageTile.rows / 256, 256, 256), LatLng)

      val formatOptions = new NetCDFOptions
      formatOptions.setBandNames(new util.ArrayList(util.Arrays.asList("B04", "B03", "B02")))
      formatOptions.setAddBandStatistics(addStatistics)
      val samples = NetCDFRDDWriter.saveSamplesSpatial(
        layer,
        "/tmp",
        polygons = polygons,
        sampleNames = new util.ArrayList(sampleNames.asJava),
        options = formatOptions,
        filenamePrefix = Some("prefixTest"),
      )

      assertEquals(1, samples.size())
      val sample = samples.get(0)
      val assets = sample.assets
      assertEquals(1, assets.size())
      val metadata = assets.get("openEO").toStacMap(sample.projectedExtent)
      assertEquals(LatLng.epsgCode.get, metadata.get("proj:epsg"))
      assertArrayEquals(expectedShape, metadata.get("proj:shape").asInstanceOf[Array[Int]])
      val bbox = polygon.extent match {
        case extent => Array(extent.xmin, extent.ymin, extent.xmax, extent.ymax)
      }
      assertArrayEquals(bbox, metadata.get("proj:bbox").asInstanceOf[Array[Double]], 0.01)
      assertTrue(metadata.containsKey("bands"))
      assertTrue(metadata.get("bands").isInstanceOf[java.util.ArrayList[_]])
      val bands = metadata.get("bands").asInstanceOf[java.util.ArrayList[java.util.HashMap[String, Any]]]
      assertEquals(3, bands.size())
      bands.forEach(band => {
        assertTrue(band.containsKey("name"))
        assertEquals(addStatistics, band.containsKey("statistics"))
        val statistics = band.getOrDefault("statistics", null).asInstanceOf[util.HashMap[String, Number]]
        assertEquals(expectedStatistics, statistics)
      })
    }

    val polygon1 = MultiPolygon(
      Polygon(
        (-18.0, 30.0),
        (-18.0, 60.0),
        (18.0, 60.0),
        (18.0, 30.0),
        (-18.0, 30.0),
      ),
    )
    val arrayDim = 512
    val arrayTile0 = IntArrayTile(Array.fill(arrayDim * arrayDim / 4)(0) ++ Array.fill(arrayDim * arrayDim / 2)(30) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
    val imageTile0 = arrayTile0.convert(UShortUserDefinedNoDataCellType(256)).mutable
    testStatistics(imageTile = imageTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 75, "minimum", 0.0, "maximum", 30.0, "mean", 20.0, "stddev", 14.142135623730951)))
    val arrayTile1 = IntArrayTile(Array.fill(arrayDim * arrayDim)(256), arrayDim, arrayDim)
    val imageTile1 = arrayTile1.convert(DoubleUserDefinedNoDataCellType(256)).mutable
    testStatistics(imageTile = imageTile1, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)))
    val arrayTile2 = IntArrayTile(Array.fill(arrayDim * arrayDim / 2)(256) ++ Array.fill(arrayDim * arrayDim / 8)(30) ++ Array.fill(arrayDim * arrayDim / 8)(10) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
    val imageTile2 = arrayTile2.convert(UShortUserDefinedNoDataCellType(256)).mutable
    testStatistics(imageTile = imageTile2, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 25, "minimum", 10.0, "maximum", 30.0, "mean", 20.0, "stddev", 10)))
    val imageTile3 = arrayTile2.convert(UShortCellType).mutable
    testStatistics(imageTile = imageTile3, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 10, "maximum", 256, "mean", 197.0, "stddev", 102.3132444994293)))
    testStatistics(imageTile = imageTile0, addStatistics = false)
    testStatistics(imageTile = imageTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 0.0, "maximum", 30.0, "mean", 15.0, "stddev", 15.0)), polygon = polygon1, expectedShape = Array(86, 52))
    val imageTile4 = arrayTile2.convert(UShortUserDefinedNoDataCellType(256)).mutable
    testStatistics(imageTile = imageTile4, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)), polygon = polygon1, expectedShape = Array(86, 52))
  }

  @Disabled("underlying data is no longer available")
  @Test
  def testWriteSingleNetCDF(): Unit = {
    val date = ZonedDateTime.of(LocalDate.of(2020, 4, 5), MIDNIGHT, UTC)
    val utm31 = CRS.fromEpsgCode(32631)


    val bbox = ProjectedExtent(ProjectedExtent(Extent(1.95, 50.95, 2.05, 51.05), LatLng).reproject(utm31), utm31)

    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"

    val layer = LayerFixtures.sentinel2TocLayerProviderUTM.readMultibandTileLayer(date, date.plusDays(10), bbox, Array(MultiPolygon(bbox.extent.toPolygon())), bbox.crs, 13, sc, datacubeParams = Some(dcParams))


    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M", "SCENECLASSIFICATION_20M")))
    val sampleFilenames: util.List[String] = assetFileNames(NetCDFRDDWriter.saveSingleNetCDF(layer, "/tmp/stitched.nc", options))
    val expectedPaths = util.Collections.singletonList("/tmp/stitched.nc")

    assertEquals(expectedPaths, sampleFilenames)
  }

  private def assetFileNames(items: util.List[Item]): util.List[String] =
    items.stream()
      .flatMap { item =>
        item.assets.values().stream().map[String] { asset => asset.href }
      }
      .collect(util.stream.Collectors.toList())

  private def allAssets(items: util.List[Item]): Iterable[Asset] = {
    for {
      item <- items.asScala
      asset <- item.assets.asScala.values
    } yield asset
  }

  @Test
  def testWriteSingleNetCDFLarge(): Unit = {

    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"

    val (layer, refTile) = LayerFixtures.aSpacetimeTileLayerRdd(20, 20, nbDates = 10)

    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M")))
    options.setAddBandStatistics(false) // Statistics are covered by other tests
    val items = NetCDFRDDWriter.writeRasters(layer, "/tmp/stitched.nc", options)
    val sampleFilenames: util.List[String] = assetFileNames(items)
    val expectedPaths = util.Collections.singletonList("/tmp/stitched.nc")

    assertEquals(expectedPaths, sampleFilenames)
    val ds = NetcdfDatasets.openDataset("/tmp/stitched.nc", true, null)
    try {
      val b04 = ds.findVariable("TOC-B04_10M")
      assertArrayEquals(Array(10, refTile.rows, refTile.cols), b04.getShape)
      val dates = ds.findVariable("t").read()
      assertEquals(9, dates.getInt(9) - dates.getInt(0))
      // Read just a pixel from the last date and one from a deliberate gap.
      val pixel = Array(1, 1, 1)
      assertEquals(refTile.get(512, 512), b04.read(Array(9, 512, 512), pixel).getInt(0))
      assertEquals(-128, b04.read(Array(0, 256, 256), pixel).getInt(0))
    } finally ds.close()

    val assets = allAssets(items)

    for (asset <- assets) {
      assertEquals("int8", asset.dataType)
      assertEquals(-128, asset.nodata.byteValue())
    }
  }

  @Test
  def testWriteNetCDFAttributes(): Unit = {
    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"
    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M")))

    val layerDefault = LayerFixtures.aSpacetimeTileLayerRddShortFillValue(20, 20)
    val sampleFilenames: util.List[String] = assetFileNames(NetCDFRDDWriter.writeRasters(layerDefault, "/tmp/stitched.nc", options))
    val expectedPaths = util.Collections.singletonList("/tmp/stitched.nc")
    assertEquals(expectedPaths, sampleFilenames)

    val ds = NetcdfDatasets.openDataset("/tmp/stitched.nc", true, null)
    val b04 = ds.findVariable("TOC-B04_10M")

    assertEquals(2, ds.findDimension("t").getLength)

    val unsigned = b04.attributes().findAttributeIgnoreCase("_Unsigned")
    assertEquals("true", unsigned.getValue(0))

    val longName = b04.attributes().findAttributeIgnoreCase("long_name")
    assertEquals("TOC-B04_10M", longName.getValue(0))

    val units = b04.attributes().findAttributeIgnoreCase("units")
    assertEquals("", units.getValue(0))

    val fillValueDefault = b04.attributes().findAttributeIgnoreCase("_fillValue")
    assertEquals(-1.toShort, fillValueDefault.getValue(0))


    val gridMapping = b04.attributes().findAttributeIgnoreCase("grid_mapping")
    assertEquals("crs", gridMapping.getValue(0))


    val chunking = b04.attributes().findAttributeIgnoreCase("_ChunkSizes")
    assertEquals(1, chunking.getValue(0))
    assertEquals(256, chunking.getValue(1))
    assertEquals(256, chunking.getValue(2))

    assertEquals("t", b04.getDimension(0).getShortName)
    assertEquals("y", b04.getDimension(1).getShortName)
    assertEquals("x", b04.getDimension(2).getShortName)

    assertEquals(2, b04.getShape(0))
    assertEquals(1024, b04.getShape(1))
    assertEquals(1024, b04.getShape(2))

    assertEquals("uint", b04.getDataType.toString)
    assertEquals(2, b04.getElementSize)


    val layerChosen = LayerFixtures.aSpacetimeTileLayerRddShortFillValue(20, 20, fillValue = 9)
    val sampleFilenamesChosen: util.List[String] = assetFileNames(NetCDFRDDWriter.writeRasters(layerChosen, "/tmp/stitched.nc", options))
    assertEquals(expectedPaths, sampleFilenamesChosen)

    val dsChosen = NetcdfDatasets.openDataset("/tmp/stitched.nc", true, null)
    val b04Chosen = dsChosen.findVariable("TOC-B04_10M")

    assertEquals(2, dsChosen.findDimension("t").getLength)

    val unsignedChosen = b04Chosen.attributes().findAttributeIgnoreCase("_Unsigned")
    assertEquals("true", unsignedChosen.getValue(0))

    val longNameChosen = b04Chosen.attributes().findAttributeIgnoreCase("long_name")
    assertEquals("TOC-B04_10M", longNameChosen.getValue(0))
    val unitsChosen = b04Chosen.attributes().findAttributeIgnoreCase("units")
    assertEquals("", unitsChosen.getValue(0))

    val fillValueChosen = b04Chosen.attributes().findAttributeIgnoreCase("_fillValue")
    assertEquals(9.toShort, fillValueChosen.getValue(0))

    val gridMappingChosen = b04Chosen.attributes().findAttributeIgnoreCase("grid_mapping")
    assertEquals("crs", gridMappingChosen.getValue(0))

    val chunkingChosen = b04Chosen.attributes().findAttributeIgnoreCase("_ChunkSizes")
    assertEquals(1, chunkingChosen.getValue(0))
    assertEquals(256, chunkingChosen.getValue(1))
    assertEquals(256, chunkingChosen.getValue(2))

    assertEquals("t", b04Chosen.getDimension(0).getShortName)
    assertEquals("y", b04Chosen.getDimension(1).getShortName)
    assertEquals("x", b04Chosen.getDimension(2).getShortName)

    assertEquals(2, b04Chosen.getShape(0))
    assertEquals(1024, b04Chosen.getShape(1))
    assertEquals(1024, b04Chosen.getShape(2))

    assertEquals("uint", b04Chosen.getDataType.toString)
    assertEquals(2, b04Chosen.getElementSize)

  }

  @Test
  def testWriteSingleNetCDFSpatial(): Unit = {

    val dcParams = new DataCubeParameters()
    dcParams.layoutScheme = "FloatingLayoutScheme"

    val (image, layer) = LayerFixtures.createLayerWithGaps(5, 5)

    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M")))
    val items = NetCDFRDDWriter.saveSingleNetCDFSpatial(layer, "/tmp/stitched.nc", options)
    val sampleFilenames: util.List[String] = assetFileNames(items)
    val expectedPaths = util.Collections.singletonList("/tmp/stitched.nc")

    assertEquals(expectedPaths, sampleFilenames)
    val ds = NetcdfDatasets.openDataset("/tmp/stitched.nc", true, null)
    val b04 = ds.findVariable("TOC-B04_10M")

    val chunking = b04.attributes().findAttributeIgnoreCase("_ChunkSizes")
    assertEquals(256, chunking.getValue(0))
    assertEquals(256, chunking.getValue(1))
    assertEquals("y", b04.getDimension(0).getShortName)
    assertEquals("x", b04.getDimension(1).getShortName)
    val crs = ds.findVariable("x")
    val units = crs.attributes().findAttributeIgnoreCase("units")
    assertEquals("degrees_east", units.getStringValue)

    val assets = allAssets(items)

    for (asset <- assets) {
      assertEquals("int8", asset.dataType)
      assertEquals(-128, asset.nodata.byteValue())
    }
  }

  @Test
  def testWriteSingleNetCDFSpatialItem(): Unit = {
    def testStatistics(imageTile: Tile, expectedStatistics: util.HashMap[String, Any] = null, cropBounds: Option[Extent] = None, expectedShape: Array[Int] = Array(512, 512), addStatistics: Boolean = true, retainTiles:Boolean = true): Unit = {
      val worldExtent = Extent(-180.0, -90.0, 180.0, 90.0)
      val layer = TileLayerRDDBuilders.createMultibandTileLayerRDD(SparkContext.getOrCreate(), Raster(MultibandTile(imageTile, imageTile, imageTile),worldExtent), TileLayout(imageTile.cols / 256, imageTile.rows / 256, 256, 256), LatLng)

      val options = new NetCDFOptions
      options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M")))
      options.setAddBandStatistics(addStatistics)
      options.cropBounds = cropBounds
      options.setRetainNoDataTiles(retainTiles)
      val items = NetCDFRDDWriter.saveSingleNetCDFGeneric(layer, "/tmp/stitched.nc", options)
      assertEquals(1, items.size())
      val item = items.get(0)
      assertEquals(1, item.assets.size())
      val asset = item.assets.get("openEO")
      val metadata = asset.toStacMap(item.projectedExtent)
      assertEquals(LatLng.epsgCode.get, metadata.get("proj:epsg"))
      assertArrayEquals(expectedShape, metadata.get("proj:shape").asInstanceOf[Array[Int]])
      val bbox = cropBounds match {
        case Some(extent) => Array(extent.xmin, extent.ymin, extent.xmax, extent.ymax)
        case _ => Array(-180.0, -90.0, 180.0, 90.0)
      }
      assertArrayEquals(bbox, metadata.get("proj:bbox").asInstanceOf[Array[Double]], 0.01)
      val bands = metadata.get("bands").asInstanceOf[java.util.ArrayList[java.util.HashMap[String, Any]]]
      assertEquals(3, bands.size())
      bands.forEach(band => {
        assertTrue(band.containsKey("name"))
        assertEquals(addStatistics, band.containsKey("statistics"))
        val statistics = band.getOrDefault("statistics", null).asInstanceOf[util.HashMap[String, Number]]
        assertEquals(expectedStatistics, statistics)
      })

      assertEquals(imageTile.cellType, asset.cellType)
    }

    val arrayDim = 512
    Seq(true,false).foreach { retainTiles =>
      val arrayTile0 = IntArrayTile(Array.fill(arrayDim * arrayDim / 4)(0) ++ Array.fill(arrayDim * arrayDim / 2)(30) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
      val imageTile0 = arrayTile0.convert(DoubleUserDefinedNoDataCellType(256)).mutable
      testStatistics(imageTile = imageTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 75, "minimum", 0.0, "maximum", 30.0, "mean", 20.0, "stddev", 14.142135623730951)), retainTiles = retainTiles)
      val arrayTile1 = IntArrayTile(Array.fill(arrayDim * arrayDim)(256), arrayDim, arrayDim)
      val imageTile1 = arrayTile1.convert(DoubleUserDefinedNoDataCellType(256)).mutable
      testStatistics(imageTile = imageTile1, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)))
      val arrayTile2 = IntArrayTile(Array.fill(arrayDim * arrayDim / 2)(256) ++ Array.fill(arrayDim * arrayDim / 8)(30) ++ Array.fill(arrayDim * arrayDim / 8)(10) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
      val imageTile2 = arrayTile2.convert(UShortUserDefinedNoDataCellType(256)).mutable
      testStatistics(imageTile = imageTile2, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 25, "minimum", 10.0, "maximum", 30.0, "mean", 20.0, "stddev", 10)), retainTiles = retainTiles)
      val arrayTile3 = IntArrayTile(Array.fill(arrayDim * arrayDim / 2)(256) ++ Array.fill(arrayDim * arrayDim / 8)(30) ++ Array.fill(arrayDim * arrayDim / 8)(10) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
      testStatistics(imageTile = arrayTile3, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 10, "maximum", 256, "mean", 197.0, "stddev", 102.3132444994293)), retainTiles = retainTiles)
      val imageTile3 = arrayTile3.convert(UShortCellType).mutable
      testStatistics(imageTile = imageTile3, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 10, "maximum", 256, "mean", 197.0, "stddev", 102.3132444994293)), retainTiles = retainTiles)
      testStatistics(imageTile = imageTile0, addStatistics = false)
      testStatistics(imageTile = imageTile0, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 100, "minimum", 0.0, "maximum", 30.0, "mean", 15.0, "stddev", 15.0)), cropBounds = Some(Extent(-18.0, 30.0, 18.0, 60)), expectedShape = Array(86, 52), retainTiles = retainTiles)
      val imageTile4 = arrayTile2.convert(UShortUserDefinedNoDataCellType(256)).mutable
      testStatistics(imageTile = imageTile4, expectedStatistics = new util.HashMap[String, Any](util.Map.of("valid_percent", 0.0)), cropBounds = Some(Extent(-18.0, 30.0, 18.0, 60)), expectedShape = Array(86, 52), retainTiles = retainTiles)

      val cropCols = 300
      val cropRows = 200
      val unalignedCrop = Extent(-180.0, 90.0 - cropRows * 180.0 / arrayDim, -180.0 + cropCols * 360.0 / arrayDim, 90.0)
      def unaligned(noDataLeftHalf: Boolean): ArrayTile = IntArrayTile(
        Array.tabulate(arrayDim * arrayDim) { i =>
          val col = i % arrayDim
          val row = i / arrayDim
          if (col >= cropCols || row >= cropRows) 999          // outside crop: must be ignored
          else if (noDataLeftHalf && col < cropCols / 2) 256   // NoData
          else if (row < cropRows / 2) 10
          else 30
        }, arrayDim, arrayDim, noDataValue = 256)

      // fully valid inside crop: padding must not lower valid_percent or raise maximum
      testStatistics(imageTile = unaligned(noDataLeftHalf = false),
        expectedStatistics = new util.HashMap[String, Any](util.Map.of(
          "valid_percent", 100, "minimum", 10.0, "maximum", 30.0, "mean", 20.0, "stddev", 10)),
        expectedShape = Array(cropRows, cropCols), cropBounds = Some(unalignedCrop))

      // half NoData inside crop: total must be 300*200, not tile-padded
      testStatistics(imageTile = unaligned(noDataLeftHalf = true),
        expectedStatistics = new util.HashMap[String, Any](util.Map.of(
          "valid_percent", 50, "minimum", 10.0, "maximum", 30.0, "mean", 20.0, "stddev", 10)),
        expectedShape = Array(cropRows, cropCols), cropBounds = Some(unalignedCrop))

    }
  }

  @Test
  def testSparseLargePartition(@TempDir dir: Path): Unit = {
    // All 12 MiB of pixels are in one partition, with eight empty partitions.
    val input = LayerFixtures.aSpacetimeTileLayerRddArrayTile(IntArrayTile.fill(42, 256, 256), 1, 1, nbDates = 16)
    val empty = sc.parallelize(Seq.empty[(SpaceTimeKey, MultibandTile)], 8)
    val sparse = ContextRDD(input.union(empty), input.metadata)
    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("red", "green", "blue")))
    val path = dir.resolve("skewed.nc").toString
    val existingCaches = sc.getPersistentRDDs.keySet
    NetCDFRDDWriter.saveSingleNetCDF(sparse, path, options)
    assertEquals(existingCaches, sc.getPersistentRDDs.keySet)
    val ds = NetcdfDatasets.openDataset(path, true, null)
    try {
      assertEquals(16, ds.findDimension("t").getLength)
      assertEquals(42, ds.findVariable("red").read(Array(15, 0, 0), Array(1, 1, 1)).getInt(0))
    } finally ds.close()
  }

  @Test
  def testSparsePartitionsWithSubDayDates(@TempDir dir: Path): Unit = {
    val input = LayerFixtures.aSpacetimeTileLayerRddArrayTile(IntArrayTile.fill(7, 64, 64), 1, 1, nbDates = 2)
    val origin = NetCDFRDDWriter.fixedTimeOffset.toInstant.toEpochMilli
    val tiles = input.map { case (key, tile) =>
      val offset = if (key.time.getDayOfMonth == 2) 7201000L else -500L
      (SpaceTimeKey(key.col, key.row, origin + offset), tile)
    }.repartition(40)
    val sparse = ContextRDD(tiles, input.metadata)
    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("red", "green", "blue")))
    val path = dir.resolve("sparse.nc").toString
    sparse.cache()
    try {
      val existingCaches = sc.getPersistentRDDs.keySet
      NetCDFRDDWriter.saveSingleNetCDF(sparse, path, options)
      assertEquals(existingCaches, sc.getPersistentRDDs.keySet)
      val ds = NetcdfDatasets.openDataset(path, true, null)
      try {
        val dates = ds.findVariable("t").read()
        assertEquals(2L, dates.getSize)
        assertEquals(-1, dates.getInt(0))
        assertEquals(7201, dates.getInt(1))
        assertEquals(7, ds.findVariable("blue").read(Array(1, 0, 0), Array(1, 1, 1)).getInt(0))
      } finally ds.close()
    } finally sparse.unpersist()
  }

  @Test
  def testWriteSingleNetCDFMultipleSamplesOnADay(): Unit = {
    val date1 = ZonedDateTime.parse("1990-01-02T00:00:00Z")
    val extentTAP3857 = Extent(564389 - 10, 6659413 - 10, 565503 + 10, 6660301 + 10)

    for {
      date2 <- List(date1.plusDays(2), date1.plusHours(2))
    } {
      val dates = List(date1, date2)
      val dataCubeContextRDD: MultibandTileLayerRDD[SpaceTimeKey] = LayerFixtures.randomNoiseLayer(
        extent = extentTAP3857,
        crs = CRS.fromName("EPSG:3857"),
        dates = Some(dates)
      )
      val options = new NetCDFOptions
      options.setBandNames(new util.ArrayList(util.Arrays.asList("band")))
      val items = NetCDFRDDWriter.saveSingleNetCDF(
        dataCubeContextRDD,
        "tmp/testWriteSingleNetCDFMultipleSamplesOnADay_" + date2.toString.replace(":", "_") + ".nc",
        options
      )
      val sampleFilenames: util.List[String] = assetFileNames(items)
      val ds = NetcdfDatasets.openDataset(sampleFilenames.get(0), true, null)
      try {
        // When the samples are in the same day, they should still be separate.
        assertEquals(dates.length, ds.findDimension("t").getLength)
        val time = ds.findVariable("t").read()
        assertEquals(if (date2 == date1.plusDays(2)) 2 else 7200, time.getInt(1) - time.getInt(0))
      } finally ds.close()

      val assets = allAssets(items)

      for (asset <- assets) {
        assertEquals("int8", asset.dataType)
        assertEquals(-1, asset.nodata.byteValue())
      }
    }
  }

  @Test
  def testSetupNetCDF(): Unit = {
    def setup(netCdfDataType: DataType, nodata: Option[Number]) = {

      val dimMapping = new util.HashMap[String, String]()
      dimMapping.put("t", "myTimeDim")
      val attributes = new util.HashMap[String, String]()
      attributes.put("title", "my netcdf file")
      val file = NetCDFRDDWriter.setupNetCDF(
        "test.nc",
        RasterExtent(Extent(0, 0, 10, 10), 512, 512),
        Seq(ZonedDateTime.parse("2021-05-01T00:00:00Z"), ZonedDateTime.parse("2021-05-10T00:00:00Z")),
        new util.ArrayList(util.Arrays.asList("b1", "b2")),
        LatLng, netCdfDataType, nodata, dimMapping,
        TemporalResolution.days,
        attributes, null
      )
      assertEquals("my netcdf file", file.findGlobalAttribute("title").getStringValue())
      assertNotNull(file.findVariable("myTimeDim"))
      assertNotNull(file.findVariable("crs"))
      file.close()
    }

    setup(DataType.UBYTE, Some(5))
    setup(DataType.FLOAT, Some(Float.NaN))

    //boolean not supported by library
    //setup(BitCellType)
    setup(DataType.USHORT, None)
    setup(DataType.INT, Some(255))
  }


  @Test
  def testNetCDFBandAttributes(): Unit = {
    def setup(netCdfDataType: DataType, nodata: Option[Number]) = {

      val dimMapping = new util.HashMap[String, String]()
      dimMapping.put("t", "myTimeDim")
      val attributes = new util.HashMap[String, String]()
      attributes.put("title", "my netcdf file")
      val bandMetadata = new util.HashMap[String, util.Map[String, String]]()
      val metadataB1 = new util.HashMap[String, String]()
      metadataB1.put("SCALE", "1.23")
      metadataB1.put("OFFSET", "4.56")
      bandMetadata.put("b1", metadataB1)
      val file = NetCDFRDDWriter.setupNetCDF(
        "test.nc",
        RasterExtent(Extent(0, 0, 10, 10), 512, 512),
        Seq(ZonedDateTime.parse("2021-05-01T00:00:00Z"), ZonedDateTime.parse("2021-05-10T00:00:00Z")),
        new util.ArrayList(util.Arrays.asList("b1", "b2")),
        LatLng, netCdfDataType, nodata, dimMapping,
        TemporalResolution.days,
        attributes, bandMetadata
      )
      assertEquals("my netcdf file", file.findGlobalAttribute("title").getStringValue())
      assertNotNull(file.findVariable("myTimeDim"))
      assertNotNull(file.findVariable("crs"))
      assertNotNull(file.findVariable("b1"))
      val b1 = file.findVariable("b1")
      assertNotNull(b1.findAttribute("long_name"))
      assertNotNull(b1.findAttribute("units"))
      assertNotNull(b1.findAttribute("_FillValue"))
      assertNotNull(b1.findAttribute("scale_factor"))
      assertNotNull(b1.findAttribute("add_offset"))
      assertNotNull(b1.findAttribute("grid_mapping"))
      assertNotNull(b1.findAttribute("_ChunkSizes"))
      assertNotNull(file.findVariable("b2"))
      val b2 = file.findVariable("b2")
      assertNotNull(b2.findAttribute("long_name"))
      assertNotNull(b2.findAttribute("units"))
      assertNotNull(b2.findAttribute("_FillValue"))
      assertNull(b2.findAttribute("scale_factor"))
      assertNull(b2.findAttribute("add_offset"))
      assertNotNull(b2.findAttribute("grid_mapping"))
      assertNotNull(b2.findAttribute("_ChunkSizes"))
      file.close()
    }

    setup(DataType.UBYTE, Some(5))
    setup(DataType.FLOAT, Some(Float.NaN))

    //boolean not supported by library
    //setup(BitCellType)
    setup(DataType.USHORT, None)
    setup(DataType.INT, Some(255))
  }

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasGdalInstalled")
  @Test
  def testDifferentCellTypes(@TempDir temporaryFolder: Path):Unit = {
    val layoutCols = 2
    val layoutRows = 2
    val arrayDim = 512
    val arrayTile = IntArrayTile(Array.fill(arrayDim * arrayDim / 4)(0) ++ Array.fill(arrayDim * arrayDim / 2)(30) ++ Array.fill(arrayDim * arrayDim / 4)(256), arrayDim, arrayDim)
    val targetDir = temporaryFolder.toString

    def checkCellTypes(cellTypes:Array[CellType], expectedCellType:CellType,fileName:String = ".nc"):Unit = {
      val layer = LayerFixtures.aSpacetimeTileLayerRddWithCellTypes(arrayTile, layoutCols, layoutRows, cellTypes)
      val path = targetDir + "/" + fileName
      val options = new NetCDFOptions
      options.setBandNames(new util.ArrayList(util.Arrays.asList("TOC-B04_10M", "TOC-B03_10M", "TOC-B02_10M")))
      val items = NetCDFRDDWriter.saveSingleNetCDFGeneric(layer, path, options)
      val rasterSource = GDALRasterSource(s"""NETCDF:"$path":TOC-B04_10M""")
      val Some(multiBandRaster) = rasterSource.read()
      val raster = multiBandRaster.mapTile(_.band(0)) // first timestamp
      assertTrue(raster.cellType.equalDataType(expectedCellType))
    }

    checkCellTypes(Array(IntCellType, ShortCellType, UShortCellType, FloatCellType), FloatCellType, "testCellType01.nc")
    checkCellTypes(Array(ShortCellType, UShortCellType), IntCellType, "testCellType02.nc")
    checkCellTypes(Array(UShortCellType, UShortCellType), UShortCellType, "testCellType03.nc")
    checkCellTypes(Array(UShortCellType, ShortCellType), IntCellType, "testCellType04.nc")
    checkCellTypes(Array(ByteCellType, UByteCellType), ShortCellType, "testCellType05.nc")
    checkCellTypes(Array(UByteCellType, UByteCellType), UByteCellType, "testCellType06.nc")
    checkCellTypes(Array(UByteCellType, ByteCellType), ShortCellType, "testCellType07.nc")
    checkCellTypes(Array(IntCellType, DoubleCellType, FloatCellType), DoubleCellType, "testCellType08.nc")
    checkCellTypes(Array(IntCellType, ShortCellType, ByteCellType), IntCellType, "testCellType09.nc")
    checkCellTypes(Array(IntCellType, FloatCellType), FloatCellType, "testCellType10.nc")
    checkCellTypes(Array(FloatCellType, IntCellType), FloatCellType, "testCellType11.nc")
  }

  @Test
  def testResolveBandVariableNames(): Unit = {
    val reserved = Set("x", "y", "t", "crs")
    assertEquals(
      Seq(
        "TOC-B04_10M",
        "Flat:1",
        "250m_16_days_EVI",
        "250m_16_days_VI_Quality",
        "250m_16_days_pixel_reliability",
        "VH_VV",
        "band_1",
        "band_-neg",
        "a_b",
        "a_b_1",
        "crs_1",
        "x_1",
        "band"
      ),
      NetCDFRDDWriter.resolveBandVariableNames(
        Seq(
          "TOC-B04_10M",
          "Flat:1",
          "250m 16 days EVI",
          "250m 16 days VI Quality",
          "250m 16 days pixel reliability",
          "VH/VV",
          "band.1",
          "-neg",
          "a b",
          "a.b",
          "crs",
          "x",
          "   "
        ),
        reserved
      )
    )
  }

  @Test
  def testWriteSingleNetCDFWithModisBandNames(@TempDir temporaryFolder: Path): Unit = {
    val arrayTile = IntArrayTile(Array.fill(64 * 64)(42), 64, 64)
    val layer = LayerFixtures.aSpacetimeTileLayerRddArrayTile(arrayTile, 2, 2, nbDates = 2)
    val path = temporaryFolder.resolve("modis_mod13q1.nc").toString
    val bandNames = util.Arrays.asList(
      "250m 16 days VI Quality",
      "250m 16 days EVI",
      "250m 16 days pixel reliability"
    )
    val bandsMetadata = new util.HashMap[String, util.Map[String, String]]()
    val eviMeta = new util.HashMap[String, String]()
    eviMeta.put("SCALE", "0.0001")
    eviMeta.put("OFFSET", "0.0")
    bandsMetadata.put("250m 16 days EVI", eviMeta)

    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(bandNames))
    options.setBandsMetadata(bandsMetadata)
    options.setAddBandStatistics(true)

    val items = NetCDFRDDWriter.saveSingleNetCDFGeneric(layer, path, options)
    assertEquals(1, items.size())
    val asset = items.get(0).assets.get("openEO")
    assertEquals(
      Seq("250m_16_days_VI_Quality", "250m_16_days_EVI", "250m_16_days_pixel_reliability"),
      asset.bandNames
    )
    assertTrue(asset.bandStatistics.contains("250m_16_days_EVI"))

    val ds = NetcdfDatasets.openDataset(path, false, null)
    try {
      val evi = ds.findVariable("250m_16_days_EVI")
      assertNotNull(evi)
      assertEquals("250m 16 days EVI", evi.findAttribute("long_name").getStringValue)
      assertEquals("crs", evi.findAttribute("grid_mapping").getStringValue)
      assertEquals(0.0001f, evi.findAttribute("scale_factor").getNumericValue.floatValue(), 1e-7f)
      assertEquals(42, evi.read("0,0,0").getInt(0))

      val viQuality = ds.findVariable("250m_16_days_VI_Quality")
      assertNotNull(viQuality)
      assertEquals("250m 16 days VI Quality", viQuality.findAttribute("long_name").getStringValue)

      val reliability = ds.findVariable("250m_16_days_pixel_reliability")
      assertNotNull(reliability)
      assertEquals("250m 16 days pixel reliability", reliability.findAttribute("long_name").getStringValue)
    } finally {
      ds.close()
    }
  }

  @Test
  def testWriteSingleNetCDFWithSlashAndCollidingBandNames(@TempDir temporaryFolder: Path): Unit = {
    val arrayTile = IntArrayTile(Array.fill(64 * 64)(7), 64, 64)
    val layer = LayerFixtures.aSpacetimeTileLayerRddArrayTile(arrayTile, 2, 2, nbDates = 1)
    val path = temporaryFolder.resolve("special_bands.nc").toString
    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("VH/VV", "VH VV", "crs")))

    val items = NetCDFRDDWriter.saveSingleNetCDFGeneric(layer, path, options)
    assertEquals(Seq("VH_VV", "VH_VV_1", "crs_1"), items.get(0).assets.get("openEO").bandNames)

    val ds = NetcdfDatasets.openDataset(path, false, null)
    try {
      val vhvv = ds.findVariable("VH_VV")
      assertNotNull(vhvv)
      assertEquals("VH/VV", vhvv.findAttribute("long_name").getStringValue)
      assertEquals(7, vhvv.read("0,0,0").getInt(0))

      val vhvv1 = ds.findVariable("VH_VV_1")
      assertNotNull(vhvv1)
      assertEquals("VH VV", vhvv1.findAttribute("long_name").getStringValue)
      assertEquals(7, vhvv1.read("0,0,0").getInt(0))

      val crsBand = ds.findVariable("crs_1")
      assertNotNull(crsBand)
      assertEquals("crs", crsBand.findAttribute("long_name").getStringValue)
      assertEquals(7, crsBand.read("0,0,0").getInt(0))

      val crsVar = ds.findVariable("crs")
      assertNotNull(crsVar)
      assertNotNull(crsVar.findAttribute("crs_wkt"))
    } finally {
      ds.close()
    }
  }

  @Test
  def testWriteSingleNetCDFWithColonBandNames(@TempDir temporaryFolder: Path): Unit = {
    val arrayTile = IntArrayTile(Array.fill(64 * 64)(7), 64, 64)
    val layer = LayerFixtures.aSpacetimeTileLayerRddArrayTile(arrayTile, 2, 2, nbDates = 1)
    val path = temporaryFolder.resolve("colon_bands.nc").toString
    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList("Flat:1", "Flat:2", "Flat:3")))
    options.setAddBandStatistics(true)

    val items = NetCDFRDDWriter.saveSingleNetCDFGeneric(layer, path, options)
    val asset = items.get(0).assets.get("openEO")
    assertEquals(Seq("Flat:1", "Flat:2", "Flat:3"), asset.bandNames)
    assertTrue(asset.bandStatistics.contains("Flat:1"))

    val ds = NetcdfDatasets.openDataset(path, false, null)
    try {
      for (name <- Seq("Flat:1", "Flat:2", "Flat:3")) {
        val v = ds.findVariable(name)
        assertNotNull(v)
        assertEquals(name, v.attributes().findAttribute("long_name").getStringValue)
        assertEquals(7, v.read("0,0,0").getInt(0))
      }
    } finally {
      ds.close()
    }
  }

  @Test
  def testSaveSamplesWithModisBandNames(@TempDir temporaryFolder: Path): Unit = {
    val polygon = MultiPolygon(Polygon((-180.0, -90.0), (-180.0, 90.0), (180.0, 90.0), (180.0, -90.0), (-180.0, -90.0)))
    val arrayTile = IntArrayTile(Array.fill(64 * 64)(11), 64, 64)
    val layer = LayerFixtures.aSpacetimeTileLayerRddArrayTile(arrayTile, 2, 2, nbDates = 2)
    val polygons = ProjectedPolygons(polygon, CRS.fromEpsgCode(4326))

    val options = new NetCDFOptions
    options.setBandNames(new util.ArrayList(util.Arrays.asList(
      "250m 16 days VI Quality",
      "250m 16 days EVI",
      "250m 16 days pixel reliability"
    )))
    options.setAddBandStatistics(true)

    val items = NetCDFRDDWriter.saveSamples(
      layer,
      temporaryFolder.toString,
      polygons = polygons,
      sampleNames = new util.ArrayList(util.Arrays.asList("0")),
      options = options,
      filenamePrefix = Some("modis")
    )
    assertEquals(1, items.size())
    val asset = items.get(0).assets.get("openEO")
    assertEquals(
      Seq("250m_16_days_VI_Quality", "250m_16_days_EVI", "250m_16_days_pixel_reliability"),
      asset.bandNames
    )
    assertTrue(asset.bandStatistics.contains("250m_16_days_EVI"))

    val ds = NetcdfDatasets.openDataset(asset.href, false, null)
    try {
      val evi = ds.findVariable("250m_16_days_EVI")
      assertNotNull(evi)
      assertEquals("250m 16 days EVI", evi.findAttribute("long_name").getStringValue)
      assertEquals(11, evi.read("0,0,0").getInt(0))
    } finally {
      ds.close()
    }
  }
}
