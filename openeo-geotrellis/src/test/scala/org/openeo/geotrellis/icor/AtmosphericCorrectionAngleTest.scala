package org.openeo.geotrellis.icor

import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey, TileLayerMetadata}
import geotrellis.proj4.LatLng
import geotrellis.raster._
import geotrellis.spark.ContextRDD
import geotrellis.spark.util.SparkUtils
import geotrellis.vector.Extent
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.api.java.JavaSparkContext
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertNotEquals, assertThrows, assertTrue}
import org.junit.jupiter.api.Test
import org.openeo.geotrellis.EmptyMultibandTile

import java.time.Instant
import java.util.Locale
import scala.jdk.CollectionConverters._

class AtmosphericCorrectionAngleTest {
  private val key = SpaceTimeKey(0, 0, Instant.parse("2019-04-11T10:50:29Z").toEpochMilli)
  private val noOverride = Double.NaN
  private def constant(value: Float): Tile = FloatConstantTile(value, 2, 1)
  private def pixels(left: Float, right: Float): Tile = FloatArrayTile(Array(left, right), 2, 1)
  private val sunMeans = Seq("sunZenithMean" -> constant(45), "sunAzimuthMean" -> constant(200))
  private val sunAngles = Seq("sunZenithAngles" -> constant(35), "sunAzimuthAngles" -> constant(170))
  private val viewMeans = Seq("viewZenithMean" -> constant(5), "viewAzimuthMean" -> constant(200))
  private val viewAngles = Seq("viewZenithAngles" -> constant(30), "viewAzimuthAngles" -> constant(100))
  private val shortView = Seq("vza" -> constant(9), "vaa" -> constant(190))

  private def select(bands: Seq[(String, Tile)], sza: Double = noOverride, vza: Double = noOverride,
                     raa: Double = noOverride): (Tile, Tile, Tile, Tile) = {
    val (names, tiles) = bands.unzip
    new AtmosphericCorrection.Sentinel2Angles(names, sza, vza, raa).select(key, MultibandTile(tiles))
  }

  private def values(angles: (Tile, Tile, Tile, Tile)): Seq[Double] = {
    val (sza, vza, saa, vaa) = angles
    Seq(sza, vza, saa, vaa).map(_.getDouble(0, 0))
  }

  @Test
  def namesAreCaseInsensitiveAndPreferenceDoesNotDependOnBandOrder(): Unit = {
    val bands = sunMeans ++ viewMeans ++ sunAngles ++ viewAngles ++ shortView
    val reversed = bands.reverse.map { case (name, tile) => name.toUpperCase(Locale.ROOT) -> tile }
    assertEquals(Seq(35.0, 30.0, 170.0, 100.0), values(select(bands)))
    assertEquals(values(select(bands)), values(select(reversed)))
    assertEquals(Seq(45.0, 9.0, 200.0, 190.0), values(select(sunMeans ++ viewMeans ++ shortView)))
  }

  @Test
  def legacyMixedViewNamesStillWork(): Unit = {
    val shortZenith = Seq(shortView.head, viewMeans.last)
    val shortAzimuth = Seq(viewMeans.head, shortView.last)
    assertEquals(Seq(45.0, 9.0, 200.0, 200.0), values(select(sunMeans ++ shortZenith)))
    assertEquals(Seq(45.0, 5.0, 200.0, 190.0), values(select(sunMeans ++ shortAzimuth)))
    assertEquals(values(select(sunMeans ++ viewMeans)), values(select(sunMeans ++ shortZenith ++ Seq(viewMeans.head))))
  }

  @Test
  def missingOrUnusablePerPixelViewFallsBackToBothMeans(): Unit = {
    val missingAzimuth = Seq(viewAngles.head)
    val noViewData = Seq("viewZenithAngles" -> constant(Float.NaN), viewAngles.last)
    val nonOverlapping = Seq("viewZenithAngles" -> pixels(30, Float.NaN), "viewAzimuthAngles" -> pixels(Float.NaN, 100))
    for (extra <- Seq(missingAzimuth, noViewData, nonOverlapping)) {
      assertEquals(Seq(45.0, 5.0, 200.0, 200.0), values(select(sunMeans ++ viewMeans ++ extra)))
    }
  }

  @Test
  def sunAnglesFallBackIndependentlyAndZeroDegreesIsData(): Unit = {
    val typedNoData = FloatUserDefinedNoDataCellType(-9999f)
    val bands = (sunMeans ++ viewMeans).map { case (name, tile) => name -> tile.convert(typedNoData) } ++ Seq(
      "sunZenithAngles" -> FloatConstantTile(0, 2, 1, typedNoData),
      "sunAzimuthAngles" -> FloatArrayTile(Array(-9999f, -9999f), 2, 1, typedNoData)
    )
    assertEquals(Seq(0.0, 5.0, 200.0, 200.0), values(select(bands)))
  }

  @Test
  def overridesOnlyRequireTheRemainingAngles(): Unit = {
    assertEquals(Seq(44.0, 4.0, 220.0, 0.0), values(select(Seq("B02" -> constant(2000)), sza = 44, vza = 4, raa = 220)))
    assertEquals(Seq(45.0, 4.0, 200.0, 100.0), values(select(sunMeans ++ Seq(viewAngles.last), vza = 4)))
    assertEquals(Seq(45.0, 30.0, 220.0, 0.0), values(select(Seq(sunMeans.head, viewAngles.head), raa = 220)))
    assertEquals(Seq(45.0, 5.0, 200.0, 190.0), values(select(Seq("SZA" -> constant(45), "SAA" -> constant(200),
      "VZA" -> constant(5), "VAA" -> constant(190)))))
  }

  @Test
  def unusableAndMissingAnglesGiveActionableErrors(): Unit = {
    val missing = assertThrows(classOf[IllegalArgumentException], () =>
      select(sunMeans ++ Seq(viewAngles.head, viewMeans.last)))
    assertTrue(missing.getMessage.startsWith("Missing Sentinel-2 view angle pair"))
    assertTrue(missing.getMessage.contains(key.toString))
    assertTrue(missing.getMessage.contains("Loaded bands: sunZenithMean, sunAzimuthMean, viewZenithAngles, viewAzimuthMean"))
    assertTrue(missing.getMessage.contains("Load viewZenithMean and viewAzimuthMean"))

    val unusable = assertThrows(classOf[IllegalArgumentException], () => select(sunMeans ++ Seq(
      "viewZenithAngles" -> constant(Float.NaN), viewAngles.last,
      viewMeans.head, "viewAzimuthMean" -> constant(Float.NaN)
    )))
    assertTrue(unusable.getMessage.startsWith("No usable Sentinel-2 view angle pair"))

    val missingSun = assertThrows(classOf[IllegalArgumentException], () => select(viewMeans))
    assertTrue(missingSun.getMessage.contains("Load sunZenithMean or supply the sza override"))
  }

  private def withLocalSpark(test: SparkContext => Unit): Unit = {
    val conf = new SparkConf().set("spark.ui.enabled", "false").set("spark.driver.bindAddress", "127.0.0.1")
    val sc = SparkUtils.createLocalSparkContext("local[1]", getClass.getSimpleName, conf)
    try test(sc) finally sc.stop()
  }

  private def correctWithSmac(sc: SparkContext, tile: MultibandTile, names: Seq[String], mission: String = "SENTINEL2",
                              appendDebugBands: Boolean = true): (SpaceTimeKey, MultibandTile) = {
    val extent = Extent(0, 0, tile.cols, tile.rows)
    val layout = LayoutDefinition(extent, TileLayout(1, 1, tile.cols, tile.rows))
    val metadata = TileLayerMetadata(tile.cellType, layout, extent, LatLng, KeyBounds(key, key))
    val options = Seq(noOverride, noOverride, noOverride, 0.0, 0.1, 0.3, 0.3).asJava
    val cube = ContextRDD(sc.parallelize(Seq(key -> tile), 1), metadata)
    new AtmosphericCorrection().correct("SMAC", JavaSparkContext.fromSparkContext(sc), cube, names.asJava, options,
      "SRTM", mission, appendDebugBands).first()
  }

  @Test
  def smacUsesFallbackAndPreservesPartialAngleNoData(): Unit = withLocalSpark { sc =>
    val reflectance = Seq("B02" -> constant(2000))
    def correct(bands: Seq[(String, Tile)], mission: String = "SENTINEL2"): MultibandTile = {
      val (names, tiles) = bands.unzip
      correctWithSmac(sc, MultibandTile(tiles), names, mission)._2
    }

    val legacySun = Seq("sunZenithAngles" -> sunMeans.head._2, "sunAzimuthAngles" -> sunMeans.last._2)
    val mean = correct(reflectance ++ legacySun ++ viewMeans)
    // Same SMAC geometry and TOA reflectance as testSMAC's independent reference value (0.1621434).
    assertEquals(1621.0, mean.band(0).getDouble(0, 0), 0.0)
    val gmlBands = reflectance ++ legacySun ++ viewMeans ++ viewAngles.map { case (name, _) => name -> constant(Float.NaN) }
    val gml = correct(gmlBands)
    assertArrayEquals(mean.band(0).toArrayDouble(), gml.band(0).toArrayDouble())
    assertEquals(gmlBands.size + 6, gml.bandCount)
    for (debugBand <- 0 until 6)
      assertArrayEquals(mean.band(5 + debugBand).toArrayDouble(), gml.band(gmlBands.size + debugBand).toArrayDouble())
    assertTrue(gml.band(5).getDouble(0, 0).isNaN) // Source view angle remains unchanged.

    val partial = correct(reflectance ++ legacySun ++ viewMeans ++ Seq(
      "viewZenithAngles" -> pixels(30, Float.NaN), viewAngles.last
    ))
    assertNotEquals(mean.band(0).getDouble(0, 0), partial.band(0).getDouble(0, 0))
    assertTrue(isData(partial.band(0).getDouble(0, 0)))
    assertTrue(isNoData(partial.band(0).getDouble(1, 0)))
    assertEquals(3000.0, partial.band(8).getDouble(0, 0), 0.0)

    val landsat = correct(reflectance ++ Seq("SZA" -> constant(45), "SAA" -> constant(200),
      "VZA" -> constant(5), "VAA" -> constant(200)) ++ viewAngles, "LANDSAT8")
    assertArrayEquals(mean.band(0).toArrayDouble(), landsat.band(0).toArrayDouble())
  }

  @Test
  def tilesWithoutReflectanceArePreservedWithoutAngleBands(): Unit = withLocalSpark { sc =>
    val empty = new EmptyMultibandTile(2, 1, FloatConstantNoDataCellType, 1)
    val withAncillary = MultibandTile(pixels(Float.NaN, Float.NaN), constant(42))
    val inputs = Seq(empty -> Seq("B02"), withAncillary -> Seq("B02", "ancillary"))

    for ((input, names) <- inputs; debug <- Seq(false, true)) {
      val (resultKey, result) = correctWithSmac(sc, input, names, appendDebugBands = debug)
      assertEquals(key, resultKey)
      assertEquals(input.cellType, result.cellType)
      assertEquals(input.bandCount + (if (debug) 6 else 0), result.bandCount)
      for (i <- 0 until input.bandCount)
        assertArrayEquals(input.band(i).toArrayDouble(), result.band(i).toArrayDouble())
      for (i <- input.bandCount until result.bandCount)
        assertTrue(result.band(i).toArrayDouble().forall(_.isNaN))
    }
  }
}
