package org.openeo.geotrellis.png

import ar.com.hjg.pngj.PngReader
import geotrellis.proj4.LatLng
import geotrellis.raster.ColorRamps
import geotrellis.spark._
import geotrellis.spark.util.SparkUtils
import geotrellis.vector.{Extent, ProjectedExtent}
import io.findify.s3mock.S3Mock
import org.apache.spark.SparkContext
import org.junit.jupiter.api.Assertions.{assertEquals, assertNull, assertTrue}
import org.junit.jupiter.api.condition.EnabledIf
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test}
import org.junitpioneer.jupiter.SetEnvironmentVariable
import org.openeo.geotrellis.LayerFixtures
import org.openeo.geotrellis.creo.CreoS3Utils
import org.openeo.geotrellis.stac.{Item, MediaType}
import software.amazon.awssdk.services.s3.model.{CreateBucketRequest, GetObjectRequest}

import java.io.File
import java.nio.file.{Files, Path, Paths}
import java.util
import scala.jdk.CollectionConverters._

object PngTest {
  private var sc: SparkContext = _

  @BeforeAll
  def setupSpark(): Unit = {
    // originally geotrellis.spark.util.SparkUtils.createLocalSparkContext
    val conf = SparkUtils.createSparkConf
      .setMaster("local[2]")
      .setAppName(PngTest.getClass.getName)
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      // .set("spark.kryo.registrationRequired", "true") // this requires e.g. RasterSource to be registered too
      .set("spark.kryo.registrator", Seq(
        classOf[geotrellis.spark.store.kryo.KryoRegistrator].getName,
        classOf[org.openeo.geotrellis.png.KryoRegistrator].getName) mkString ","
      )

    sc = new SparkContext(conf)
  }

  @AfterAll
  def tearDownSpark(): Unit =
    sc.stop()
}

class PngTest {

  private def assertPngAsset(item: Item, expectedHref: String): Unit = {
    assertEquals(Set("openEO"), item.assets.keySet.asScala.toSet)
    val asset = item.assets.get("openEO")
    assertEquals(expectedHref, asset.href)
    assertEquals(MediaType.Png, asset.mediaType)
    assertEquals("uint8", asset.dataType)
    assertNull(asset.nodata)
  }

  @Test
  def testSaveStitched(@TempDir outDir: Path): Unit = {
    val tileLayerRDD = LayerFixtures.aSpacetimeTileLayerRdd(8, 4)

    val spatialLayer = tileLayerRDD._1.toSpatial()

    val singleBand = spatialLayer.withContext {
      _.mapValues(_.subsetBands(0))
    }
    val opts = new PngOptions
    opts.setColorMap(new util.ArrayList(java.util.Arrays.asList(10, 20, 584854)))

    val path = outDir.resolve("testSaveStitched.png").toString
    val item = saveStitched(singleBand, path, null, opts)

    assertTrue(Files.exists(Paths.get(path)))
    assertPngAsset(item, path)
    assertEquals(LatLng, item.crs)
    assertEquals(singleBand.metadata.extent, item.bbox)
    assertTrue(item.toJson.contains("\"proj:epsg\":4326"), item.toJson)
  }

  @Test
  def testSaveStitchedColormap(@TempDir outDir: Path): Unit = {
    val bbox = ProjectedExtent(Extent(3.25, 50.976, 3.255, 50.979), LatLng) // within LayerFixtures.defaultExtent
    val tileLayerRDD = LayerFixtures.aSpacetimeTileLayerRdd(8, 4)

    val spatialLayer = tileLayerRDD._1.toSpatial()

    val singleBand = spatialLayer.withContext {
      _.mapValues(_.subsetBands(0))
    }
    val opts = new PngOptions

    opts.setColorMap(ColorRamps.BlueToRed.toColorMap(Range(0, 256).toArray))
    opts.setTemporalExtent("2017-01-01T00:00:00Z", "2017-01-15T00:00:00Z")

    val path = outDir.resolve("testSaveStitchedColormap.png").toString
    val item = saveStitched(singleBand, path, bbox.extent, opts)

    assertPngAsset(item, path)
    assertEquals(LatLng, item.crs)
    assertEquals(bbox.extent.intersection(singleBand.metadata.extent).get, item.bbox)
    assertEquals("2017-01-01T00:00:00Z", item.startDatetime)
    assertEquals("2017-01-15T00:00:00Z", item.endDatetime)
    assertEquals("2017-01-01T00:00:00Z", item.properties.get("start_datetime"))
    assertEquals("2017-01-15T00:00:00Z", item.properties.get("end_datetime"))

    val reader = new PngReader(new File(path))
    try assertTrue(reader.imgInfo.indexed)
    finally reader.close()
  }

  @EnabledIf("org.openeo.geotrelliscommon.TestConditions#hasS3Credentials")
  @SetEnvironmentVariable(key = "SWIFT_URL", value = "http://localhost:8001")
  @Test
  def testSaveStitchedS3(): Unit = {
    val s3Port = 8001
    val bucket = "foo"
    val prefix = "j-abc123"
    val filename = "testSaveStitchedS3.png"
    val key = s"$prefix/$filename"

    def savePngToS3(): Item = {
      val tileLayerRDD = LayerFixtures.aSpacetimeTileLayerRdd(8, 4)

      val spatialLayer = tileLayerRDD._1.toSpatial()

      val singleBand = spatialLayer.withContext {
        _.mapValues(_.subsetBands(0))
      }

      val opts = new PngOptions
      opts.setColorMap(ColorRamps.BlueToRed.toColorMap((0 to 255).toArray))
      saveStitched(singleBand, s"s3://$bucket/$key", cropBounds = null, opts)
    }

    val s3 = S3Mock(s3Port)
    s3.start

    try {
      val s3Client = CreoS3Utils.getCreoS3Client()
      try {
        val createBucket = CreateBucketRequest.builder().bucket(bucket).build()
        s3Client.createBucket(createBucket)

        val item = savePngToS3()
        assertPngAsset(item, s"s3://$bucket/$key")

        val in = s3Client.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build())
        try new PngReader(in) // will throw on faulty PNG
        finally in.close()
      } finally s3Client.close()
    } finally s3.shutdown
  }
}
