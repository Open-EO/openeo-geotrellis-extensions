package org.openeo.geotrellis.sharding

import geotrellis.layer.{KeyBounds, LayoutDefinition, SpaceTimeKey, TileLayerMetadata}
import geotrellis.raster.GridBounds
import geotrellis.spark.MultibandTileLayerRDD
import geotrellis.vector.Extent
import org.openeo.geotrellis.GeneralUtils.gridBoundsFor
import org.openeo.geotrellis.OpenEOProcesses

object ShardPlanner {

  /**
   * Divides the output of a single save of the layer with the given metadata into shards of `shardSizePixels` x `shardSizePixels`
   * pixels (smaller at the border). Shards are aligned with the tiles of the output.
   *
   * @param cropBounds the extent that is saved, in the CRS of the layer; null for the extent of the layer
   */
  def planShards(metadata: TileLayerMetadata[_], cropBounds: Extent, shardSizePixels: Int): ShardPlan = {
    planShards(metadata, cropBounds, shardSizePixels, shardSizePixels)
  }

  /**
   * Divides the output of a single save of the layer with the given metadata into shards of `shardHeightPixels` x `shardWidthPixels`
   * pixels (smaller at the border). Shards are aligned with the tiles of the output.
   *
   * @param cropBounds the extent that is saved, in the CRS of the layer; null for the extent of the layer
   */
  def planShards(metadata: TileLayerMetadata[_], cropBounds: Extent, shardHeightPixels: Int, shardWidthPixels: Int): ShardPlan = {
    val tileCols = metadata.tileCols
    val tileRows = metadata.tileRows
    if (shardWidthPixels <= 0 || shardHeightPixels <= 0 || shardWidthPixels % tileCols != 0 || shardHeightPixels % tileRows != 0) {
      throw new IllegalArgumentException(
        s"the shard size ${shardHeightPixels}x$shardWidthPixels is not a multiple of the tile size ${tileRows}x$tileCols")
    }

    // same grid as OutputPreprocessing.preProcess
    val re = metadata.toRasterExtent()
    val gridBounds = gridBoundsFor(re, Option(cropBounds).getOrElse(metadata.extent), clamp = true)
    val outputExtent = re.extentFor(gridBounds, clamp = false)
    val rows = gridBounds.height
    val cols = gridBounds.width
    val cellWidth = metadata.cellwidth
    val cellHeight = metadata.cellheight

    val tileGridCols = (cols + tileCols - 1) / tileCols
    val tileGridRows = (rows + tileRows - 1) / tileRows
    val shardCols = shardWidthPixels / tileCols
    val shardRows = shardHeightPixels / tileRows

    val shards = new java.util.ArrayList[ShardInfo]()
    for (rowMin <- 0 until tileGridRows by shardRows; colMin <- 0 until tileGridCols by shardCols) {
      val colMax = math.min(colMin + shardCols, tileGridCols) - 1
      val rowMax = math.min(rowMin + shardRows, tileGridRows) - 1
      val extent = Extent(
        outputExtent.xmin + colMin * tileCols * cellWidth,
        math.max(outputExtent.ymin, outputExtent.ymax - (rowMax + 1) * tileRows * cellHeight),
        math.min(outputExtent.xmax, outputExtent.xmin + (colMax + 1) * tileCols * cellWidth),
        outputExtent.ymax - rowMin * tileRows * cellHeight
      )
      shards.add(new ShardInfo(shards.size(), GridBounds(colMin, rowMin, colMax, rowMax), extent))
    }

    new ShardPlan(outputExtent, rows, cols, tileRows, tileCols, metadata.crs,
      pixelOffset(metadata.layout, outputExtent).isDefined, shards, shardHeightPixels, shardWidthPixels)
  }

  /**
   * Position (row, column), in pixels, of the upper left corner of the layout in the pixel grid starting at the
   * upper left corner of the output; None if the pixels of the layout are not on that grid.
   */
  def pixelOffset(layout: LayoutDefinition, outputExtent: Extent): Option[(Int, Int)] = {
    val colOffset = (layout.extent.xmin - outputExtent.xmin) / layout.cellSize.width
    val rowOffset = (outputExtent.ymax - layout.extent.ymax) / layout.cellSize.height
    val tolerance = 1e-6
    if (math.abs(colOffset - math.rint(colOffset)) < tolerance && math.abs(rowOffset - math.rint(rowOffset)) < tolerance) {
      Some((math.rint(rowOffset).toInt, math.rint(colOffset).toInt))
    } else {
      None
    }
  }

  /**
   * Position (row, column), in tiles, of the first tile of the layout in the grid of tiles starting at the upper left corner
   * of the output; None if the tiles of the layout are not on that grid.
   */
  def tileOffset(layout: LayoutDefinition, outputExtent: Extent): Option[(Int, Int)] = {
    val tileWidth = layout.cellSize.width * layout.tileCols
    val tileHeight = layout.cellSize.height * layout.tileRows
    val colOffset = (layout.extent.xmin - outputExtent.xmin) / tileWidth
    val rowOffset = (outputExtent.ymax - layout.extent.ymax) / tileHeight
    val tolerance = 1e-6
    if (math.abs(colOffset - math.rint(colOffset)) < tolerance && math.abs(rowOffset - math.rint(rowOffset)) < tolerance) {
      Some((math.rint(rowOffset).toInt, math.rint(colOffset).toInt))
    } else {
      None
    }
  }

  /**
   * Returns the sorted distinct instants (epoch milliseconds) of `rdd` without running a Spark job, when they can be
   * determined reliably from the partitioner's sparse key list or from single-instant key bounds.
   * Returns `None` when the instants can only be discovered by computing the shards.
   */
  def knownTimeAxis(rdd: MultibandTileLayerRDD[SpaceTimeKey], plan: ShardPlan): Option[Array[Long]] = {
    val keyBounds: Option[KeyBounds[SpaceTimeKey]] = rdd.metadata.bounds match {
      case kb: KeyBounds[SpaceTimeKey] => Some(kb)
      case _ => None
    }
    val offset = plan.pixelOffset(rdd.metadata.layout)

    OpenEOProcesses.findPartitionerKeys(rdd) match {
      case Some(keys) if keys.nonEmpty =>
        val filtered = keys.filter { k =>
          val inBounds = keyBounds.forall { kb =>
            k.instant >= kb.minKey.instant && k.instant <= kb.maxKey.instant &&
              k.col >= kb.minKey.col && k.col <= kb.maxKey.col &&
              k.row >= kb.minKey.row && k.row <= kb.maxKey.row
          }
          val inPlan = offset.forall { case (pixelRowOffset, pixelColOffset) =>
            val tileY0 = k.row * plan.tileRows + pixelRowOffset
            val tileX0 = k.col * plan.tileCols + pixelColOffset
            tileY0 + plan.tileRows > 0 && tileY0 < plan.rows &&
              tileX0 + plan.tileCols > 0 && tileX0 < plan.cols
          }
          inBounds && inPlan
        }
        val instants = filtered.map(_.temporalKey.instant).distinct.sorted
        if (instants.nonEmpty) Some(instants) else None

      case _ =>
        keyBounds.collect {
          case kb if kb.minKey.instant == kb.maxKey.instant => Array(kb.minKey.instant)
        }
    }
  }
}
