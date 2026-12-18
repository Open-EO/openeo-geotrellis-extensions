package org.openeo.geotrellis


import geotrellis.layer._
import geotrellis.raster._
import geotrellis.raster.crop._
import geotrellis.raster.stitch._
import geotrellis.spark._
import geotrellis.util._
import geotrellis.vector._
import org.apache.spark.Partitioner
import org.apache.spark.rdd.RDD

import scala.reflect._

object RegridFixed {
  /**
   * This is a copy of geotrellis Regrid, which set force=true when cropping tiles.
   * This avoids memory inflation during shuffle of the rdd.
   * https://github.com/Open-EO/openeo-geotrellis-extensions/issues/191
   *
   * @param start
   * @param end
   * @param ordering$N$0
   * @tparam N
   */

  private case class Interval[N : Ordering](start: N, end: N) {
    val ord = implicitly[Ordering[N]]
    assert(ord.compare(start, end) < 1, "Row/col intervals must begin before they end")

    // let the interval be start to end, inclusive
    def intersect(that: Interval[N]) = {
      Interval(if (ord.compare(this.start, that.start) > 0) this.start else that.start,
        if (ord.compare(this.end, that.end) < 0) this.end else that.end)
    }
  }

  /**
   * Compute the new key bounds after regridding from (oldW x oldH) tiles to (tileCols x tileRows) tiles.
   * This is a pure function on the bounds and tile dimensions, useful for computing a target partitioner
   * without duplicating the bounds logic inside `apply`.
   */
  def computeNewBounds[K: SpatialComponent: ClassTag](
      bounds: Bounds[K], oldW: Int, oldH: Int, tileCols: Int, tileRows: Int): Bounds[K] = {
    bounds match {
      case KeyBounds(minKey, maxKey) =>
        val SpatialKey(ulCol, ulRow) = minKey.getComponent[SpatialKey]
        val SpatialKey(lrCol, lrRow) = maxKey.getComponent[SpatialKey]
        val pxXrange = Interval(ulCol * oldW.toLong, (lrCol + 1) * oldW.toLong - 1)
        val pxYrange = Interval(ulRow * oldH.toLong, (lrRow + 1) * oldH.toLong - 1)

        val newMinKey = SpatialKey((pxXrange.start / tileCols).toInt, (pxYrange.start / tileRows).toInt)
        val newMaxKey = SpatialKey((pxXrange.end / tileCols).toInt, (pxYrange.end / tileRows).toInt)

        KeyBounds(minKey.setComponent[SpatialKey](newMinKey), maxKey.setComponent[SpatialKey](newMaxKey))
      case EmptyBounds =>
        EmptyBounds
    }
  }

  def apply[
    K: SpatialComponent: ClassTag,
    V: ClassTag: Stitcher: * => CropMethods[V],
    M: Component[*, LayoutDefinition]: Component[*, Bounds[K]]
  ](layer: RDD[(K, V)] with Metadata[M], tileCols: Int, tileRows: Int, partitioner: Option[Partitioner] = None): RDD[(K, V)] with Metadata[M] = {
    val md = layer.metadata
    val ld = md.getComponent[LayoutDefinition]

    if(ld.tileLayout.tileCols == tileCols && ld.tileLayout.tileRows == tileRows) {
      layer
    } else {
      val ceil = { x: Double => math.ceil(x).toInt }

      val tl = ld.tileLayout
      val oldEx = ld.extent
      val CellSize(cellW, cellH) = ld.cellSize

      val (oldW, oldH) = (tl.tileCols, tl.tileRows)
      val (newW, newH) = (tileCols, tileRows)
      val ntl = TileLayout(ceil(tl.layoutCols * oldW / newW.toDouble), ceil(tl.layoutRows * oldH / newH.toDouble), tileCols, tileRows)

      // Set up a new layout where the upper-left corner of the (0,0) spatial key
      // is preserved, and the right and bottom edges are are adjusted to cover
      // the new extent of the resized tiles
      val nld = LayoutDefinition(
        Extent(
          oldEx.xmin,
          oldEx.ymax - cellH * ntl.layoutRows * tileRows,
          oldEx.xmin + cellW * ntl.layoutCols * tileCols,
          oldEx.ymax),
        ntl)

      val bounds = computeNewBounds(md.getComponent[Bounds[K]], oldW, oldH, tileCols, tileRows)

      val newMd =
        md.setComponent[LayoutDefinition](nld)
          .setComponent[Bounds[K]](bounds)

      val tiled: RDD[(K, V)] =
        layer
          .flatMap{ case (key, oldTile) => {
            val SpatialKey(oldX, oldY) = key.getComponent[SpatialKey]

            val oldXstart = oldX.toLong * oldW.toLong
            val oldYstart = oldY.toLong * oldH.toLong
            val oldXrange = Interval(oldXstart, oldXstart + oldW - 1)
            val oldYrange = Interval(oldYstart, oldYstart + oldH - 1)

            for (
              x <- (oldXstart / tileCols).toInt to (oldXrange.end.toDouble / tileCols).toInt ;
              newXrange = {
                val newXstart = x * tileCols.toLong
                Interval(newXstart, newXstart + tileCols - 1)
              } ;
              y <- (oldYstart / tileRows).toInt to (oldYrange.end.toDouble / tileRows).toInt ;
              newYrange = {
                val newYstart = y * tileRows.toLong
                Interval(newYstart, newYstart + tileRows - 1)
              }
            ) yield {
              val newKey = key.setComponent[SpatialKey](SpatialKey(x, y))

              val xSpan: Interval[Long] = oldXrange intersect newXrange
              val ySpan: Interval[Long] = oldYrange intersect newYrange
              val forceCrop = newW < 0.6*oldW || newH < 0.6*oldH
              newKey ->
                (oldTile.crop((xSpan.start - oldXstart).toInt,
                  (ySpan.start - oldYstart).toInt,
                  (xSpan.end - oldXstart).toInt,
                  (ySpan.end - oldYstart).toInt,Crop.Options(force=forceCrop)),
                  ((xSpan.start - newXrange.start).toInt, (ySpan.start - newYrange.start).toInt)
                )
            }
          }}
          .groupByKey(partitioner.getOrElse(new org.apache.spark.HashPartitioner(layer.getNumPartitions)))
          .mapValues { tiles => implicitly[Stitcher[V]].stitch(tiles, tileCols, tileRows) }

      ContextRDD(tiled, newMd)
    }
  }

  def apply[
    K: SpatialComponent: ClassTag,
    V: ClassTag: Stitcher: * => CropMethods[V],
    M: Component[*, LayoutDefinition]: Component[*, Bounds[K]]
  ](layer: RDD[(K, V)] with Metadata[M], tileSize: Int): RDD[(K, V)] with Metadata[M] = apply(layer, tileSize, tileSize, None)

}
