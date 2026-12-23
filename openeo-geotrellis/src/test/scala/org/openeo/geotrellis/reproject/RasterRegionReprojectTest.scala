package org.openeo.geotrellis.reproject

import geotrellis.proj4.{LatLng, WebMercator}
import geotrellis.raster._
import geotrellis.raster.resample.{Average, NearestNeighbor}
import geotrellis.vector.{Extent, Polygon}
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals}
import org.junit.jupiter.api.Test

class RasterRegionReprojectTest {
  @Test
  def fullTileMatchesClippingAtTheOuterCellMargins(): Unit = {
    val source = Raster[Tile](IntArrayTile((0 until 64).toArray, 8, 8), Extent(-1, -1, 1, 1))
    val target = RasterExtent(Extent(-100000, -100000, 100000, 100000), 16, 16)
    // An inset smaller than half a pixel forces clipping but leaves every cell centre inside.
    val inset = Extent(-99000, -99000, 99000, 99000)
    for (threshold <- Seq(0.0, 0.125)) {
      def reproject(region: Extent): Array[Int] =
        RasterRegionReproject.singlebandInstance.regionReproject(
          source, LatLng, WebMercator, target, region.toPolygon(), NearestNeighbor, threshold
        ).tile.toArray()

      val full = reproject(target.extent)
      assertArrayEquals(reproject(inset), full)
      assertEquals(0, full.head)
      assertEquals(63, full.last)
    }
  }

  @Test
  def clippingPreservesHolesAndIncludesRowsOnTheBoundary(): Unit = {
    val extent = Extent(0, 0, 8, 8)
    val source = Raster[Tile](IntArrayTile.fill(7, 8, 8), extent)
    val hole = Extent(3, 3, 5, 5).toPolygon()
    // The full envelope must not hide a hole. The inset puts the top and bottom
    // polygon edges exactly on the centres of rows 1 and 6.
    for (outer <- Seq(extent, Extent(0, 1.5, 8, 6.5))) {
      val region = Polygon(outer.toPolygon().getExteriorRing, hole.getExteriorRing)
      val result = RasterRegionReproject.singlebandInstance.regionReproject(
        source, LatLng, LatLng, source.rasterExtent, region, NearestNeighbor
      )
      for (row <- 0 until 8; col <- 0 until 8) {
        val inHole = (3 to 4).contains(row) && (3 to 4).contains(col)
        val outside = outer != extent && (row == 0 || row == 7)
        assertEquals(if (outside || inHole) NODATA else 7, result.tile.get(col, row), s"column $col, row $row")
      }
    }
  }

  @Test
  def aggregateResamplingUsesTheTargetCellSizeForEachBand(): Unit = {
    val extent = Extent(0, 0, 4, 4)
    val band = DoubleArrayTile(Array.tabulate(16)(_.toDouble), 4, 4)
    val source = Raster(MultibandTile(band, band.mapDouble(_ + 10)), extent)
    val result = RasterRegionReproject.multibandInstance.regionReproject(
      source, LatLng, LatLng, RasterExtent(extent, 2, 2), extent.toPolygon(), Average
    )
    assertArrayEquals(Array(2.5, 4.5, 10.5, 12.5), result.tile.band(0).toArrayDouble())
    assertArrayEquals(Array(12.5, 14.5, 20.5, 22.5), result.tile.band(1).toArrayDouble())
  }
}
