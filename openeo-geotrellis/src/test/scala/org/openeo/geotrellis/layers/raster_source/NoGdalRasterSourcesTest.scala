package org.openeo.geotrellis.layers.raster_source

import com.sun.net.httpserver.HttpServer
import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey, TileLayerMetadata}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster._
import geotrellis.raster.io.geotiff.{Base, OverviewStrategy}
import geotrellis.raster.resample.NearestNeighbor
import geotrellis.spark.ContextRDD
import geotrellis.spark.util.SparkUtils
import geotrellis.vector.{Extent, ProjectedExtent}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.openeo.geotrellis.layers.provider.{RasterSourceDefinition, ZarrRasterSourceProvider}
import org.openeo.geotrellis.zarr.{ZarrOptions, ZarrWriter}
import org.openeo.opensearch.OpenSearchResponses.{Feature, Link}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.net.{InetSocketAddress, URI}
import java.nio.file.{Files, Path, Paths}
import java.time.ZonedDateTime
import java.util

class NoGdalRasterSourcesTest {

  private val detfooJp2Path = getClass.getResource(
    "/org/openeo/geotrellis/layers/S2B_MSIL2A_20220502T103619_N0400_R008_T31UFS_20220502T123919.SAFE" +
      "/GRANULE/L2A_T31UFS_A026918_20220502T103700/QI_DATA/MSK_DETFOO_B05.jp2"
  ).getPath

  private val sampleNcPath = getClass.getResource("/org/openeo/geotrellis/netcdfCollection/openEO_0.nc").getPath

  private val modisHdfPath = Paths.get(
    "../testdata/eodata/Terra/MODIS/MOD10A1.061/2026/04/06/MOD10A1.A2026096.h26v06.061.2026098032156/" +
      "MOD10A1.A2026096.h26v06.061.2026098032156.hdf"
  ).toAbsolutePath.normalize()

  private def withHttpFileServer[T](file: Path)(f: String => T): T = {
    val bytes = Files.readAllBytes(file)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/file", exchange => {
      val method = exchange.getRequestMethod
      val rangeHeader = Option(exchange.getRequestHeaders.getFirst("Range"))
      exchange.getResponseHeaders.add("Accept-Ranges", "bytes")
      if (method == "HEAD") {
        exchange.getResponseHeaders.add("Content-Length", bytes.length.toString)
        exchange.sendResponseHeaders(200, -1)
      } else {
        rangeHeader match {
          case Some(r) if r.startsWith("bytes=") =>
            val parts = r.stripPrefix("bytes=").split("-")
            val start = parts(0).toInt
            val end = if (parts.length > 1 && parts(1).nonEmpty) math.min(parts(1).toInt, bytes.length - 1) else bytes.length - 1
            val slice = util.Arrays.copyOfRange(bytes, start, end + 1)
            exchange.getResponseHeaders.add("Content-Range", s"bytes $start-$end/${bytes.length}")
            exchange.sendResponseHeaders(206, slice.length)
            exchange.getResponseBody.write(slice)
          case _ =>
            exchange.sendResponseHeaders(200, bytes.length)
            exchange.getResponseBody.write(bytes)
        }
      }
      exchange.close()
    })
    server.start()
    try {
      f(s"http://127.0.0.1:${server.getAddress.getPort}/file")
    } finally {
      server.stop(0)
    }
  }

  private def roundTrip[T](obj: T): T = {
    val bos = new ByteArrayOutputStream()
    val oos = new ObjectOutputStream(bos)
    oos.writeObject(obj)
    oos.close()
    new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray)).readObject().asInstanceOf[T]
  }

  @Test
  def testRangeReaderUtilsNormalizePath(): Unit = {
    assertEquals("s3://eodata/S2/tile.jp2", RangeReaderUtils.normalizePath("/vsis3/EODATA/S2/tile.jp2"))
    assertEquals("s3://eodata/S2/tile.jp2", RangeReaderUtils.normalizePath("/vsis3/eodata/S2/tile.jp2"))
    assertEquals("s3://my-bucket/key.nc", RangeReaderUtils.normalizePath("/vsis3/my-bucket/key.nc"))
    assertEquals("https://example.org/a.tif", RangeReaderUtils.normalizePath("/vsicurl/https://example.org/a.tif"))
    assertEquals("s3://bucket/a.tif", RangeReaderUtils.normalizePath("s3:/bucket/a.tif"))
    assertTrue(RangeReaderUtils.isRemote("/vsis3/eodata/x.jp2"))
    assertTrue(RangeReaderUtils.isRemote("/vsicurl/https://example.org/x.nc"))
    assertFalse(RangeReaderUtils.isRemote("/tmp/local.jp2"))
  }

  @Test
  def testJp2MetadataWindowOverviewAndHttpStreaming(): Unit = {
    assumeTrue(OpenJpegDecoder.isAvailable, "libopenjp2 not installed")

    val rs = Jp2RasterSource(detfooJp2Path)
    assertEquals(CRS.fromEpsgCode(32631), rs.crs)
    assertEquals(Extent(600000.0, 5590200.0, 709800.0, 5700000.0), rs.extent)
    assertEquals(CellSize(20.0, 20.0), rs.cellSize)
    assertEquals(5490L, rs.cols)
    assertEquals(5490L, rs.rows)
    assertEquals(1, rs.bandCount)
    assertEquals(UByteCellType, rs.cellType)
    assertEquals(6, rs.resolutions.size) // base + 5 decomposition levels

    val window = GridBounds[Long](100, 200, 163, 263)
    val localRaster = rs.read(window).get
    assertEquals(64, localRaster.cols)
    assertEquals(64, localRaster.rows)

    // Verify overview selection (OverviewStrategy.DEFAULT selects a reduced level for 80m target, Base stays at 20m)
    val ovr = rs.closestOverview(CellSize(80.0, 80.0), OverviewStrategy.DEFAULT).asInstanceOf[Jp2RasterSource]
    assertTrue(ovr.reduceFactor >= 1, s"Expected reduced overview, got reduceFactor=${ovr.reduceFactor}")
    val base = rs.closestOverview(CellSize(80.0, 80.0), Base).asInstanceOf[Jp2RasterSource]
    assertEquals(0, base.reduceFactor)

    // Verify HTTP range streaming produces identical pixel values
    withHttpFileServer(Paths.get(detfooJp2Path)) { url =>
      val httpRs = Jp2RasterSource(s"/vsicurl/$url")
      assertEquals(rs.crs, httpRs.crs)
      assertEquals(rs.gridExtent, httpRs.gridExtent)
      val httpRaster = httpRs.read(window).get
      assertArrayEquals(localRaster.tile.band(0).toArray(), httpRaster.tile.band(0).toArray())
    }

    // Verify reprojection and serialization without disk access
    val lazyNonExistent = Jp2RasterSource("/does/not/exist.jp2")
    val reprojectedLazy = ReprojectingRasterSource(lazyNonExistent, LatLng)
    val copy = roundTrip(reprojectedLazy)
    assertEquals(reprojectedLazy, copy)
    assertEquals(reprojectedLazy.hashCode(), copy.hashCode())
  }

  @Test
  def testJp2TiledStitchEdgeAndOverview(): Unit = {
    assumeTrue(OpenJpegDecoder.isAvailable, "libopenjp2 not installed")

    OpenJpegDecoder.invalidateCaches()
    val rs = Jp2RasterSource(detfooJp2Path)

    // MSK_DETFOO_B05.jp2 is 5490x5490 with 2048x2048 tiles; window spans all 4 tiles around (2048, 2048)
    val crossBounds = GridBounds[Long](2032, 2032, 2063, 2063)
    val stitched = rs.read(crossBounds).get.tile.band(0)
    assertEquals(32, stitched.cols)
    assertEquals(32, stitched.rows)

    // Compare each quadrant of the stitched window against single-tile reads
    val tl = rs.read(GridBounds[Long](2032, 2032, 2047, 2047)).get.tile.band(0)
    val tr = rs.read(GridBounds[Long](2048, 2032, 2063, 2047)).get.tile.band(0)
    val bl = rs.read(GridBounds[Long](2032, 2048, 2047, 2063)).get.tile.band(0)
    val br = rs.read(GridBounds[Long](2048, 2048, 2063, 2063)).get.tile.band(0)
    for (r <- 0 until 16; c <- 0 until 16) {
      assertEquals(tl.get(c, r), stitched.get(c, r), s"TL mismatch at ($c,$r)")
      assertEquals(tr.get(c, r), stitched.get(c + 16, r), s"TR mismatch at ($c,$r)")
      assertEquals(bl.get(c, r), stitched.get(c, r + 16), s"BL mismatch at ($c,$r)")
      assertEquals(br.get(c, r), stitched.get(c + 16, r + 16), s"BR mismatch at ($c,$r)")
    }

    // Far-corner partial edge tile (tile (2, 2) has size 1394x1394)
    val edgeBounds = GridBounds[Long](5450, 5450, 5489, 5489)
    val edgeTile = rs.read(edgeBounds).get.tile.band(0)
    assertEquals(40, edgeTile.cols)
    assertEquals(40, edgeTile.rows)

    // Reduced-resolution overview crossing tile boundary (reduceFactor = 2 => tile boundary at 2048/4 = 512)
    val ovr = rs.closestOverview(CellSize(80.0, 80.0), OverviewStrategy.DEFAULT).asInstanceOf[Jp2RasterSource]
    assertEquals(2, ovr.reduceFactor)
    val ovrCross = ovr.read(GridBounds[Long](504, 504, 519, 519)).get.tile.band(0)
    assertEquals(16, ovrCross.cols)
    assertEquals(16, ovrCross.rows)

    // Far-corner edge at reduced resolution
    val ovrCols = ovr.cols
    val ovrRows = ovr.rows
    val ovrEdge = ovr.read(GridBounds[Long](ovrCols - 20, ovrRows - 20, ovrCols - 1, ovrRows - 1)).get.tile.band(0)
    assertEquals(20, ovrEdge.cols)
    assertEquals(20, ovrEdge.rows)
  }

  @Test
  def testNetCdfHttpRangeStreaming(): Unit = {
    val localRs = NetCDFRasterSource(sampleNcPath, "B01")
    val bounds = GridBounds[Long](0, 0, 31, 31)
    val localTile = localRs.read(bounds).get.tile.band(0)

    withHttpFileServer(Paths.get(sampleNcPath)) { url =>
      val httpRs = NetCDFRasterSource.fromSource(s"NETCDF:/vsicurl/$url:B01")
      assertEquals(localRs.crs, httpRs.crs)
      assertEquals(localRs.gridExtent, httpRs.gridExtent)
      assertEquals(localRs.cellType, httpRs.cellType)
      val httpTile = httpRs.read(bounds).get.tile.band(0)
      assertArrayEquals(localTile.toArray(), httpTile.toArray())
    }
  }

  @Test
  def testHdf4ModisLocalAndHttpRangeStreaming(): Unit = {
    assumeTrue(Files.exists(modisHdfPath), s"MODIS testdata not present at $modisHdfPath")

    val localRs = HDF4RasterSource(modisHdfPath.toString, "MOD_Grid_Snow_500m", "NDSI")
    assertEquals(2400L, localRs.cols)
    assertEquals(2400L, localRs.rows)
    assertEquals(ShortUserDefinedNoDataCellType(0), localRs.cellType)
    assertEquals(1, localRs.bandCount)

    val bounds = GridBounds[Long](100, 100, 115, 115)
    val localTile = localRs.read(bounds).get.tile.band(0)

    withHttpFileServer(modisHdfPath) { url =>
      val httpRs = HDF4RasterSource(url, "MOD_Grid_Snow_500m", "NDSI")
      assertEquals(localRs.gridExtent, httpRs.gridExtent)
      assertEquals(localRs.cellType, httpRs.cellType)
      val httpTile = httpRs.read(bounds).get.tile.band(0)
      assertArrayEquals(localTile.toArray(), httpTile.toArray())
    }
  }

  @Test
  def testZarrRoundTripReadAndProvider(@TempDir tempDir: Path): Unit = {
    val sc = SparkUtils.createLocalSparkContext("local[1]", appName = "ZarrRasterSourceRoundTripTest")
    try {
      val crs = CRS.fromEpsgCode(32631)
      val extent = Extent(600000.0, 5600000.0, 600320.0, 5600320.0)
      val layout = LayoutDefinition(extent, TileLayout(1, 1, 32, 32))
      val t0 = ZonedDateTime.parse("2024-06-01T00:00:00Z")
      val metadata = TileLayerMetadata[SpaceTimeKey](
        cellType = ShortConstantNoDataCellType,
        layout = layout,
        extent = extent,
        crs = crs,
        bounds = KeyBounds(SpaceTimeKey(0, 0, t0), SpaceTimeKey(0, 0, t0))
      )

      val values = Array.tabulate[Short](32 * 32)(i => (i + 1).toShort)
      val values2 = Array.tabulate[Short](32 * 32)(i => (i + 1001).toShort)
      val tile = ShortArrayTile(values, 32, 32, ShortConstantNoDataCellType)
      val tile2 = ShortArrayTile(values2, 32, 32, ShortConstantNoDataCellType)
      val rdd = ContextRDD(sc.parallelize(Seq((SpaceTimeKey(0, 0, t0), MultibandTile(tile, tile2)))), metadata)

      val zarrPath = tempDir.resolve("roundtrip.zarr").toString
      val zarrOptions = new ZarrOptions()
      zarrOptions.numberBands = 2
      zarrOptions.bandNames = Array("B04", "B08")
      ZarrWriter.saveZarr(rdd, zarrPath, zarrOptions)

      val rs = ZarrRasterSource(zarrPath, Some("B04"))
      assertEquals(crs, rs.crs)
      assertEquals(32L, rs.cols)
      assertEquals(32L, rs.rows)
      assertEquals(extent, rs.extent)
      assertEquals(1, rs.bandCount)

      val readBack = rs.read().get
      assertArrayEquals(tile.toArray(), readBack.tile.band(0).toArray())

      // Also verify ZarrRasterSourceProvider
      val link = Link(URI.create(zarrPath), title = Some("B04"))
      val feature = Feature(
        id = "zarr-item",
        bbox = extent.reproject(crs, LatLng),
        nominalDate = t0,
        links = Array(link),
        resolution = Some(10.0),
        crs = Some(crs),
        collectionId = "test"
      )
      val defn = RasterSourceDefinition(
        link = link,
        bandIndex = 0,
        feature = feature,
        rootPath = null,
        targetCellType = None,
        targetExtent = ProjectedExtent(extent, crs),
        featureExtentInLayout = None,
        targetResolution = Some(CellSize(10.0, 10.0)),
        maxResolution = CellSize(10.0, 10.0),
        datacubeParams = None,
        experimental = false,
        bandName = "B04",
        softErrors = false
      )
      assertTrue(ZarrRasterSourceProvider.canProcess(defn))
      val providerRs = ZarrRasterSourceProvider.rasterSource(defn)
      val providerRead = providerRs.read(extent).get
      assertArrayEquals(tile.toArray(), providerRead.tile.band(0).toArray())
    } finally {
      sc.stop()
    }
  }
}
