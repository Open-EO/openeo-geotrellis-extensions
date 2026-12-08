package org.openeo.geotrellis

import geotrellis.layer.{Boundable, LayoutDefinition, SpatialComponent, SpatialKey, TileLayerMetadata}
import geotrellis.proj4.CRS
import geotrellis.raster.crop.Crop.Options
import geotrellis.raster.{CroppedTile, GridBounds, MultibandTile, Tile}
import geotrellis.spark._
import geotrellis.util._
import geotrellis.vector.Extent
import org.apache.spark.rdd.RDD
import org.openeo.geotrellis.GeneralUtils.gridBoundsFor

import scala.reflect.ClassTag

/**
 * The pixel grid of a saved output, divided in tiles of `tileCols` x `tileRows` pixels that start at the upper left
 * corner of `extent`. This is the grid that a single save of the complete layer produces, see [[OutputPreprocessing.preProcess]].
 *
 * Tile positions (column, row) count from the upper left corner of the output.
 */
class OutputGrid(val extent: Extent,
                 val crs: CRS,
                 val rows: Int,
                 val cols: Int,
                 val tileRows: Int,
                 val tileCols: Int,
                 val cellWidth: Double,
                 val cellHeight: Double) extends Serializable {

  /** EPSG code of the output, or -1 if it has none. */
  def epsg: Int = crs.epsgCode.getOrElse(-1)

  def tileGridCols: Int = (cols + tileCols - 1) / tileCols

  def tileGridRows: Int = (rows + tileRows - 1) / tileRows

  /** Area covered by these tiles, clipped to the extent of the output. */
  def extentOf(tileBounds: GridBounds[Int]): Extent = Extent(
    extent.xmin + tileBounds.colMin * tileCols * cellWidth,
    math.max(extent.ymin, extent.ymax - (tileBounds.rowMax + 1) * tileRows * cellHeight),
    math.min(extent.xmax, extent.xmin + (tileBounds.colMax + 1) * tileCols * cellWidth),
    extent.ymax - tileBounds.rowMin * tileRows * cellHeight
  )

  /**
   * Position (row, column), in tiles of this grid, of the first tile of the layout; None if the tiles of the layout
   * are not on this grid.
   */
  def tileOffset(layout: LayoutDefinition): Option[(Int, Int)] = {
    if (layout.tileCols != tileCols || layout.tileRows != tileRows) return None
    val colOffset = (layout.extent.xmin - extent.xmin) / (layout.cellSize.width * layout.tileCols)
    val rowOffset = (extent.ymax - layout.extent.ymax) / (layout.cellSize.height * layout.tileRows)
    val tolerance = 1e-6
    if (math.abs(colOffset - math.rint(colOffset)) < tolerance && math.abs(rowOffset - math.rint(rowOffset)) < tolerance) {
      Some((math.rint(rowOffset).toInt, math.rint(colOffset).toInt))
    } else {
      None
    }
  }

  override def toString = s"OutputGrid($extent, ${crs.epsgCode.map("EPSG:" + _).getOrElse(crs.toProj4String)}, ${rows}x$cols pixels, ${tileRows}x$tileCols tiles)"
}

object OutputGrid {

  /**
   * The grid of a single save of a layer with this metadata, cropped to `cropBounds`.
   *
   * @param cropBounds the extent that is saved, in the CRS of the layer; null for the extent of the layer
   */
  def of(metadata: TileLayerMetadata[_], cropBounds: Extent): OutputGrid = {
    // same grid as OutputPreprocessing.preProcess
    val re = metadata.toRasterExtent()
    val gridBounds = gridBoundsFor(re, Option(cropBounds).getOrElse(metadata.extent), clamp = true)
    new OutputGrid(re.extentFor(gridBounds, clamp = false), metadata.crs, gridBounds.height, gridBounds.width,
      metadata.tileRows, metadata.tileCols, metadata.cellwidth, metadata.cellheight)
  }

  /**
   * The tiles of the layer that are at `tileBounds` of the grid, without realigning the layout: the keys stay those of
   * the layout of the layer, the returned offset (row, column) gives their position in the grid.
   * Like a single save, whatever lies beyond the extent of the grid becomes nodata, and tiles keep their full size,
   * also at the border of the grid.
   *
   * @throws IllegalStateException if the layout of the layer is not on the grid
   */
  def selectTiles[K: SpatialComponent: Boundable: ClassTag](rdd: MultibandTileLayerRDD[K], grid: OutputGrid, tileBounds: GridBounds[Int]): (RDD[(K, MultibandTile)], Int, Int) = {
    val metadata = rdd.metadata
    val (rowOffset, colOffset) = grid.tileOffset(metadata.layout).getOrElse(
      throw new IllegalStateException(s"the layout ${metadata.layout} is not on the output grid $grid"))
    val tileCols = grid.tileCols
    val tileRows = grid.tileRows
    val selected = rdd
      .crop(grid.extent, Options(force = false))
      .filter { case (k, _) =>
        val spatialKey = k.getComponent[SpatialKey]
        tileBounds.contains(spatialKey.col + colOffset, spatialKey.row + rowOffset)
      }
      .map { case (k, multibandTile) =>
        (k, multibandTile.mapBands((_: Int, t: Tile) => CroppedTile(t, GridBounds(0, 0, tileCols - 1, tileRows - 1))))
      }
    (selected, rowOffset, colOffset)
  }
}
