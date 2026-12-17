package org.openeo.geotrellis.layers

import cats.data.NonEmptyList
import geotrellis.layer.FloatingLayoutScheme
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.{CellSize, CellType, FloatConstantNoDataCellType, UShortConstantNoDataCellType}
import geotrellis.spark.util.SparkUtils
import geotrellis.vector.{Extent, MultiPolygon, ProjectedExtent}
import org.apache.spark.SparkContext
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api._
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.openeo.geotrellis.file.FixedFeaturesOpenSearchClient
import org.openeo.geotrellis.layers.provider.{ConstantMultibandRasterSource, TestMultibandRasterSourceProvider}
import org.openeo.geotrelliscommon.{BatchJobMetadataTracker, DataCubeParameters}
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}

import java.time.ZonedDateTime
import java.util.UUID

/**
 * Exercises `FileLayerProvider`'s "whole-feature" multiband raster source strategy (see
 * `RasterSourceProvider.multibandRasterSource`) using [[TestMultibandRasterSourceProvider]] - a
 * synthetic, non-Sentinel1 provider that opens one physical 4-band [[org.openeo.geotrellis.layers.provider.ConstantMultibandRasterSource]]
 * (3 asset bands plus 1 computed band)
 * per scene and serves several output bands from it in one go.
 *
 * Verifies:
 *  - output bands come back in the *requested* order, which is deliberately different from the
 *    physical band order of the underlying source, and
 *  - (via [[ConstantMultibandRasterSource.readCalls]]) how many times, and with which band indices,
 *    the physical source is actually read - for both `loadPerProduct` settings - so that future
 *    changes to the read/consolidation machinery that regress read counts are caught.
 *
 * Note on mocking: a mocking library (mockito-scala, already a test dependency of this module) is the
 * natural first choice for call counting, and was tried here (`Mockito.spy`/`mock(..., withSettings()
 * .serializable())`). It does not work in this pipeline: raster sources end up embedded inside Spark
 * task closures (via `BandCompositeRasterSource`/`Feature`) that get Kryo-serialized even in local mode, and
 * Mockito's dynamic proxies carry non-serializable invocation-history state that breaks Kryo regardless
 * of the `serializable()` mock setting. [[ConstantMultibandRasterSource]] therefore records its own
 * `read(...)` calls into a plain, Kryo-friendly, JVM-static registry instead - which works for local
 * Spark tests because the driver and "executors" share one JVM.
 */
object MultibandRasterSourceProviderTest {
  private var sc: SparkContext = _

  @BeforeAll
  def setUpSpark(): Unit =
    sc = SparkUtils.createLocalSparkContext("local[2]", appName = classOf[MultibandRasterSourceProviderTest].getName)

  @AfterAll
  def tearDownSpark(): Unit = sc.stop()
}

class MultibandRasterSourceProviderTest {
  import MultibandRasterSourceProviderTest._

  private val outputCrs      = CRS.fromEpsgCode(32631)
  private val outputCellSize = CellSize(1.0, 1.0)
  // 32x32 output, well inside sceneBboxWgs84 below.
  private val outputExtent   = Extent(500000.0, 5650000.0, 500032.0, 5650032.0)
  private val sceneBboxWgs84 = Extent(-0.450784, 50.25919, 3.680459, 52.16246)
  private val acquisitionTime = ZonedDateTime.parse("2021-06-01T10:00:00Z")

  // Physical scene band order (see TestMultibandRasterSourceProvider.PhysicalBandValues):
  // physical band 0 -> "A" (10.0), physical band 1 -> "B" (20.0), physical band 2 -> "C" (30.0).
  // Requested in a different order to verify correct re-ordering of output bands.
  private val requestedBandNames = NonEmptyList.of("C", "A", "B")
  private val expectedBandValues = Seq(30.0, 10.0, 20.0) // physical bands C, A, B respectively

  private def buildFeature(sceneId: String, declareComputedBand: Boolean = false): Feature = {
    // A computed band is declared as an extra band name on an existing link, like `sar_backscatter`'s "mask".
    val bandNamesOfA = if (declareComputedBand) Seq("A", TestMultibandRasterSourceProvider.ComputedBandName) else Seq("A")
    val links = Array(
      Link(href = TestMultibandRasterSourceProvider.href(sceneId, 0), title = Some("A"), bandNames = Some(bandNamesOfA)),
      Link(href = TestMultibandRasterSourceProvider.href(sceneId, 1), title = Some("B"), bandNames = Some(Seq("B"))),
      Link(href = TestMultibandRasterSourceProvider.href(sceneId, 2), title = Some("C"), bandNames = Some(Seq("C")))
    )

    Feature(
      id           = sceneId,
      bbox         = sceneBboxWgs84,
      nominalDate  = acquisitionTime,
      links        = links,
      resolution   = Some(outputCellSize.width),
      crs          = Some(LatLng),
      rasterExtent = Some(sceneBboxWgs84),
      collectionId = "test-multiband-collection"
    )
  }

  private def loadCube(sceneId: String, loadPerProduct: Boolean, bandNames: NonEmptyList[String] = requestedBandNames,
                       declareComputedBand: Boolean = false) = {
    val feature = buildFeature(sceneId, declareComputedBand)

    val openSearchClient = new FixedFeaturesOpenSearchClient
    openSearchClient.addFeature(feature)

    val provider = FileLayerProvider(
      openSearch             = openSearchClient,
      openSearchCollectionId = "test-multiband-collection",
      openSearchLinkTitles   = bandNames,
      rootPath               = null,
      maxSpatialResolution   = outputCellSize,
      pathDateExtractor      = SplitYearMonthDayPathDateExtractor,
      layoutScheme           = FloatingLayoutScheme(8),
    )

    val bbox           = ProjectedExtent(outputExtent, outputCrs)
    val datacubeParams  = new DataCubeParameters
    datacubeParams.layoutScheme = "FloatingLayoutScheme"
    datacubeParams.globalExtent = Some(bbox)
    datacubeParams.loadPerProduct = loadPerProduct

    provider.readMultibandTileLayer(
      from           = acquisitionTime,
      to             = acquisitionTime,
      boundingBox    = bbox,
      polygons       = Array(MultiPolygon(outputExtent.toPolygon())),
      polygons_crs   = outputCrs,
      zoom           = 0,
      sc             = sc,
      datacubeParams = Some(datacubeParams)
    )
  }

  private def runAndCollect(sceneId: String, loadPerProduct: Boolean, bandNames: NonEmptyList[String],
                            declareComputedBand: Boolean) =
    loadCube(sceneId, loadPerProduct, bandNames, declareComputedBand).values.collect()

  private def check(loadPerProduct: Boolean,
                    bandNames: NonEmptyList[String] = requestedBandNames,
                    bandValues: Seq[Double] = expectedBandValues,
                    physicalBands: Seq[Int] = Seq(2, 0, 1),
                    declareComputedBand: Boolean = false,
                    missingBandCellType: Option[CellType] = None): Unit = {
    val sceneId = s"test-scene-${UUID.randomUUID()}"
    TestMultibandRasterSourceProvider.reset()

    val tiles = runAndCollect(sceneId, loadPerProduct, bandNames, declareComputedBand)

    assertTrue(tiles.nonEmpty, "must have at least one output tile")
    tiles.foreach { tile =>
      assertEquals(bandValues.size, tile.bandCount, s"each tile must carry ${bandValues.size} bands")
      for (b <- bandValues.indices) {
        val actual = tile.band(b).getDouble(0, 0)
        if (bandValues(b).isNaN)
          assertTrue(actual.isNaN, s"band $b (loadPerProduct=$loadPerProduct) should be NoData")
        else
          assertEquals(bandValues(b), actual, 1e-9,
            s"band $b (loadPerProduct=$loadPerProduct) should carry the value of the requested band")
      }
      missingBandCellType.foreach(cellType => assertEquals(cellType, tile.band(tile.bandCount - 1).cellType))
    }

    // The physical source must be opened exactly once for the whole feature, regardless of how many
    // output bands / spatial keys are ultimately read from it.
    assertEquals(1, TestMultibandRasterSourceProvider.openCount(sceneId),
      s"physical source must be opened exactly once (loadPerProduct=$loadPerProduct)")

    val calls = ConstantMultibandRasterSource.readCalls(sceneId)
    assertTrue(calls.nonEmpty, "physical source must have been read at least once")
    // Every physical read call must request ALL bands at once, in requested output order (e.g. requested
    // bands C, A, B correspond to physical band indices 2, 0, 1). This guards the combined-read fast path in
    // BandCompositeRasterSource (one physical read for all bands).
    assertTrue(calls.forall(_ == physicalBands),
      s"expected combined multi-band read calls $physicalBands, got: $calls")

    if (loadPerProduct) {
      // "load per product" consolidates reads spatially: a single combined physical read for all
      // bands, regardless of how many output tiles/keys are produced.
      assertEquals(1, calls.size,
        s"loadPerProduct=true should issue exactly one combined read regardless of tile count, got: $calls")
    } else {
      // Without spatial consolidation, one combined read per output tile.
      assertEquals(tiles.length, calls.size,
        s"loadPerProduct=false should issue one combined read per output tile, got: $calls")
    }
  }

  @Test
  def bandsAreReturnedInRequestedOrder_loadPerProductTrue(): Unit = check(loadPerProduct = true)

  @Test
  def bandsAreReturnedInRequestedOrder_loadPerProductFalse(): Unit = check(loadPerProduct = false)

  /** A band computed by the provider, declared on another band's link (like `sar_backscatter`'s "mask"),
   *  is served from the same physical source, together with the asset bands. */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def computedBandDeclaredOnExistingLink(loadPerProduct: Boolean): Unit = check(
    loadPerProduct,
    bandNames = NonEmptyList.of("C", TestMultibandRasterSourceProvider.ComputedBandName, "A"),
    bandValues = Seq(30.0, 40.0, 10.0),
    physicalBands = Seq(2, 3, 0),
    declareComputedBand = true
  )
  
  @Test
  def sourceTrackerExcludesProvenanceAndRegistersSoftErrorCounterEarly(): Unit = {
    BatchJobMetadataTracker.setGlobalTracking(true)
    BatchJobMetadataTracker.clearGlobalTracker()
    try {
      val sceneId = s"test-scene-${UUID.randomUUID()}"
      val client = new FixedFeaturesOpenSearchClient
      client.addFeature(buildFeature(sceneId))
      val provider = FileLayerProvider(client, "test-multiband-collection", requestedBandNames, null, outputCellSize,
        SplitYearMonthDayPathDateExtractor, layoutScheme = FloatingLayoutScheme(8), maxSoftErrorsRatio = 1.0)
      val sources = provider.loadRasterSourceRDD(ProjectedExtent(outputExtent, outputCrs), acquisitionTime, acquisitionTime, 0)
      val composite = sources.head._1.asInstanceOf[BandCompositeRasterSource]
      val sourceTracker = composite.metadataTracker.get
      assertEquals(0L, sourceTracker.asDict().get(RasterTileLoader.SOFT_ERROR_MEGAPIXEL_COUNTER))
      assertTrue(sourceTracker.asDict().get("links").asInstanceOf[java.util.Map[_, _]].isEmpty)
      val links = BatchJobMetadataTracker.tracker("").asDict().get("links")
        .asInstanceOf[java.util.Map[String, java.util.List[_]]]
      assertEquals(1, links.get("test-multiband-collection").size())
    } finally {
      BatchJobMetadataTracker.setGlobalTracking(false)
      BatchJobMetadataTracker.clearGlobalTracker()
    }
  }

  /**
   * Regression test: when `multibandRasterSource` collapses 2+ consecutive present bands into a single
   * `BandSelectionRasterSource`, a subsequent missing band must still look up its own requested band name
   * for placeholder creation rather than misaligning against an earlier band's name.
   *
   * Here the physical source is integer (`UShortConstantNoDataCellType`) and the missing 3rd band is a
   * float metadata band (`granule_metadata##0`): without proper alignment, the placeholder lookup sees
   * `"A"` instead of `"granule_metadata##0"` and inserts a `UByte` placeholder, keeping the cube integer
   * instead of promoting it to `FloatConstantNoDataCellType`.
   */
  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def missingMetadataBandAfterConsecutiveMultibandRunGetsFloatPlaceholder(loadPerProduct: Boolean): Unit = {
    val sceneId = s"test-scene-${UUID.randomUUID()}"
    TestMultibandRasterSourceProvider.reset()
    TestMultibandRasterSourceProvider.sourceCellType = UShortConstantNoDataCellType

    val cube = loadCube(sceneId, loadPerProduct, NonEmptyList.of("C", "A", "granule_metadata##0"))
    val tiles = cube.values.collect()

    assertEquals(FloatConstantNoDataCellType, cube.metadata.cellType,
      s"missing metadata band after consecutive multiband run must produce a float placeholder (loadPerProduct=$loadPerProduct)")
    assertTrue(tiles.nonEmpty, "must have at least one output tile")
    tiles.foreach { tile =>
      assertEquals(3, tile.bandCount, "each tile must carry 3 bands")
      assertEquals(30.0, tile.band(0).getDouble(0, 0), 1e-9)
      assertEquals(10.0, tile.band(1).getDouble(0, 0), 1e-9)
      assertTrue(tile.band(2).getDouble(0, 0).isNaN, "missing metadata band should be NaN")
    }
    assertEquals(1, TestMultibandRasterSourceProvider.openCount(sceneId))
    assertTrue(ConstantMultibandRasterSource.readCalls(sceneId).forall(_ == Seq(2, 0)))
  }
}
