/*
 * Copyright 2016 Azavea
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.openeo.geotrellis.reproject

import geotrellis.layer._
import geotrellis.proj4._
import geotrellis.raster._
import geotrellis.raster.buffer.{BufferSizes, BufferedTile}
import geotrellis.raster.crop._
import geotrellis.raster.merge._
import geotrellis.raster.prototype._
import geotrellis.raster.reproject.ReprojectRasterExtent
import geotrellis.raster.stitch._
import geotrellis.spark._
import geotrellis.spark.buffer.BufferTilesRDD
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.reproject.Reproject
import geotrellis.util._
import geotrellis.vector._
import org.apache.spark._
import org.apache.spark.rdd._
import org.log4s._
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, ConfigurableSpaceTimePartitioner, ConfigurableSpatialPartitioner, ConfigurableSpatialPartitionerReduceZ, SparseSpaceOnlyPartitioner, SparseSpaceTimePartitioner, SparseSpatialPartitioner}

import scala.reflect.ClassTag

object TileRDDReproject {
  import geotrellis.spark.reproject.Reproject.Options
  @transient private[this] lazy val logger = getLogger

  /** Reproject a set of buffered
    * @tparam           K           Key type; requires spatial component.
    * @tparam           V           Tile type; requires the ability to stitch, crop, reproject, merge, and create.
    *
    * @param            bufferedTiles      An RDD of buffered tiles, created using the BufferTiles operation.
    * @param            metadata           The raster metadata for this keyed tile set.
    * @param            destCrs            The CRS to reproject to.
    * @param            targetLayout       Either the layout scheme or layout definition to use when re-keying the reprojected layers.
    * @param            options            Reprojection options.
    * @param            partitioner        Partitioner of the result, defined on the keys of the target layout (not the source layout).
    *                                      If empty, the partitioner of the source tiles is converted to the target layout.
    *
    * @return           The new zoom level and the reprojected keyed tile RDD.
    */
  def apply[
    K: SpatialComponent: Boundable: ClassTag,
    V <: CellGrid[Int]: ClassTag: RasterRegionReproject: * => TileMergeMethods[V]: * => TilePrototypeMethods[V]
  ](
    bufferedTiles: RDD[(K, BufferedTile[V])],
    metadata: TileLayerMetadata[K],
    destCrs: CRS,
    targetLayout: Either[LayoutScheme, LayoutDefinition],
    options: Options,
    partitioner: Option[Partitioner]
  ): (Int, RDD[(K, V)] with Metadata[TileLayerMetadata[K]]) = {
    val crs: CRS = metadata.crs
    val layout = metadata.layout
    val tileLayout: TileLayout = layout.tileLayout
    implicit val sc = bufferedTiles.context

    val sourceDataGridExtent = metadata.layout.createAlignedGridExtent(metadata.extent)
    val (targetCellSize:CellSize,targetDataExtent:Extent)=
    targetLayout match {
      case Right(l) => {
        (l.cellSize, l.createAlignedGridExtent(ProjectedExtent(metadata.extent,metadata.crs).reproject(destCrs)).extent)
      }
      case Left(l) => {
        val passthroughGridExtent = ReprojectRasterExtent(sourceDataGridExtent, metadata.crs, destCrs)
        (passthroughGridExtent.cellSize,passthroughGridExtent.extent)
      }
    }


    // inspect the change in spatial extent to get the pixel counts
    val reprojectSummary = matchReprojectRasterExtent(
      metadata.crs, destCrs,
      metadata.layout,
      metadata.bounds.toOption.map { case KeyBounds(s, e) =>
        KeyBounds(s.getComponent[SpatialKey], e.getComponent[SpatialKey])
      })
    logger.debug(s"$reprojectSummary")

    // First figure out where we're going through option yoga
    // You'll want to read [[ReprojectRasterExtent]] to grok this
    val LayoutLevel(targetZoom, targetLayerLayout) = targetLayout match {
      case Right(layoutDefinition) =>
        // A LayoutDefinition specifies a GridExtent.  The presence of this
        // option indicates that the user knows exactly the grid to resample to.
        LayoutLevel(0, layoutDefinition)

      case Left(layoutScheme: FloatingLayoutScheme) =>
        // FloatingLayoutScheme implies trying to match the resulting layout to
        // the extent of the reprojected input region.  This may require snapping
        // to a different GridExtent depending on the settings in
        // rasterReprojectOptions.
        if ((options: Reproject.Options).matchLayerExtent) {
          val tre = ReprojectRasterExtent(layout, crs, destCrs, (options: Reproject.Options).rasterReprojectOptions)

          layoutScheme.levelFor(tre.extent, tre.cellSize)
        } else {
          (options: Reproject.Options).rasterReprojectOptions.parentGridExtent match {
            case Some(ge) =>
              layoutScheme.levelFor(targetDataExtent, ge.cellSize)

            case None =>
              (options: Reproject.Options).rasterReprojectOptions.targetCellSize match {
                case Some(ct) =>
                  layoutScheme.levelFor(targetDataExtent, ct)

                case None =>
                  layoutScheme.levelFor(targetDataExtent, targetCellSize)
              }
          }
        }

      case Left(layoutScheme) =>
        // Zoomed or user-defined layout.  Cannot snap to new grid.  Only need
        // to find appropriate zoom level.
        if (options.matchLayerExtent) {
          val tre = ReprojectRasterExtent(
            sourceDataGridExtent, crs, destCrs,
            (options: Reproject.Options).rasterReprojectOptions.copy(
              parentGridExtent=None, targetCellSize=None, targetRasterExtent=None))

          layoutScheme.levelFor(tre.extent, tre.cellSize)
        } else {
          val tre = ReprojectRasterExtent(
            sourceDataGridExtent, crs, destCrs,
            (options: Reproject.Options).rasterReprojectOptions)

          if ((options: Reproject.Options).rasterReprojectOptions.targetCellSize.isDefined
              || (options: Reproject.Options).rasterReprojectOptions.parentGridExtent.isDefined) {
            // options targetCellSize or parentGridExtent will have effected cellSize
            layoutScheme.levelFor(tre.extent, tre.cellSize)
          } else {
            val cellSize: CellSize = reprojectSummary.cellSize
            layoutScheme.levelFor(tre.extent, cellSize)
          }
        }
    }

    val rasterReprojectOptions = (options: Reproject.Options).rasterReprojectOptions.copy(
      parentGridExtent = Some(targetLayerLayout),
      targetCellSize = None,
      targetRasterExtent = None
    )

    val newMetadata = {
      metadata.copy(
        crs = destCrs,
        layout = targetLayerLayout,
        extent = targetDataExtent,
        bounds = metadata.bounds.setSpatialBounds(
          KeyBounds(targetLayerLayout.mapTransform.extentToBounds(targetDataExtent)))
      )
    }

    val newLayout = newMetadata.layout
    val maptrans = newLayout.mapTransform

    val targetPartitioner: Option[Partitioner] = {
      val sourceNumPartitions = bufferedTiles.getNumPartitions
      val tileCountRatio = targetToSourceTileCountRatio(reprojectSummary, tileLayout, newLayout)

      // the partitioner argument is in the target layout, the partitioner of the source tiles is in the source layout
      val inTargetLayout = partitioner.orElse(bufferedTiles.partitioner.map { sourcePartitioner =>
        partitionerToTargetLayout(sourcePartitioner, spatialKeyRemapper(layout, crs, newLayout, destCrs), newMetadata.bounds, indexReductionIncrease(tileCountRatio))
      })
      adaptPartitionerToDownsampling(inTargetLayout, sourceNumPartitions, tileCountRatio, newMetadata.bounds)
    }

    val rrp = implicitly[org.openeo.geotrellis.reproject.RasterRegionReproject[V]]

    val stagedTiles: RDD[(K, (Raster[V], RasterExtent, Polygon))] =
      bufferedTiles
        .mapPartitions { partition =>
          partition.flatMap { case (key, BufferedTile(tile, gridBounds)) => {
            val innerExtent = key.getComponent[SpatialKey].extent(layout)
            val innerRasterExtent = RasterExtent(innerExtent, gridBounds.width, gridBounds.height)
            val outerGridBounds =
              GridBounds(
                -gridBounds.colMin,
                -gridBounds.rowMin,
                tile.cols - gridBounds.colMin - 1,
                tile.rows - gridBounds.rowMin - 1
              )
            val outerExtent = innerRasterExtent.extentFor(outerGridBounds, clamp = false)
            val destRegion = ProjectedExtent(innerExtent, crs).reprojectAsPolygon(destCrs, 0.05)

            maptrans.keysForGeometry(destRegion).map { newKey =>
              val destRE = RasterExtent(maptrans(newKey), newLayout.tileLayout.tileCols, newLayout.tileLayout.tileRows)
              (key.setComponent[SpatialKey](newKey), (Raster(tile, outerExtent), destRE, destRegion))
            }
          }}
        }

    def createCombiner(tup: (Raster[V], RasterExtent, Polygon)) = {
        val (raster, destRE, destRegion) = tup
        rrp.regionReproject(raster, crs, destCrs, destRE, destRegion, rasterReprojectOptions.method, rasterReprojectOptions.errorThreshold).tile
      }

    def mergeValues(reprojectedTile: V, toReproject: (Raster[V], RasterExtent, Polygon)) = {
      val (raster, destRE, destRegion) = toReproject
      val destRaster = Raster(reprojectedTile, destRE.extent)
      // RDD.combineByKey contract allows us to safely re-use and mutate the accumulator, reprojectedTile
      rrp.regionReprojectMutable(raster, crs, destCrs, destRaster, destRegion, rasterReprojectOptions.method, rasterReprojectOptions.errorThreshold).tile
    }

    def mergeCombiners(reproj1: V, reproj2: V) = reproj1.merge(reproj2)

    val tiled: RDD[(K, V)] =
      targetPartitioner match {
        case Some(part) => stagedTiles.combineByKey(createCombiner, mergeValues, mergeCombiners, partitioner = part)
        case None => stagedTiles.combineByKey(createCombiner, mergeValues, mergeCombiners)
      }

    (targetZoom, ContextRDD(tiled, newMetadata))
  }

  /** Reproject a keyed tile RDD.
    *
    * @tparam           K           Key type; requires spatial component.
    * @tparam           V           Tile type; requires the ability to stitch, crop, reproject, merge, and create.
    *
    * @param            rdd                The keyed tile RDD.
    * @param            destCrs            The CRS to reproject to.
    * @param            targetLayout       The layout scheme to use when re-keying the reprojected layers.
    * @param            options            Reprojection options.
    * @param            partitioner        Partitioner of the result, defined on the keys of the target layout (not the source layout).
    *                                      If empty, the partitioner of the source tiles is converted to the target layout.
    *
    * @return           The new zoom level and the reprojected keyed tile RDD.
    */
  def apply[
    K: SpatialComponent: Boundable: ClassTag,
    V <: CellGrid[Int]: ClassTag: RasterRegionReproject: Stitcher: * => CropMethods[V]: * => TileMergeMethods[V]: * => TilePrototypeMethods[V]
  ](
    rdd: RDD[(K, V)] with Metadata[TileLayerMetadata[K]],
    destCrs: CRS,
    targetLayout: Either[LayoutScheme, LayoutDefinition],
    options: Options,
    partitioner: Option[Partitioner]
  ): (Int, RDD[(K, V)] with Metadata[TileLayerMetadata[K]]) = {
    if(rdd.metadata.crs == destCrs) {
      val layout = rdd.metadata.layout

      val (zoom, bail) =
        targetLayout match {
          case Left(layoutScheme) =>
            val LayoutLevel(zoom, newLayout) = layoutScheme.levelFor(layout.extent, layout.cellSize)
            (zoom, newLayout == layout)
          case Right(layoutDefinition) =>
            (0, layoutDefinition == layout)
        }

      if(bail) {
        // This is a no-op, just return the source
        (zoom, rdd)
      } else {
        // We are tiling against a new layout but we
        // don't need to worry about buffers since the source and target are
        // in the same CRS.
        apply(rdd, destCrs, targetLayout, bufferSize = 0, options = options, partitioner = partitioner)
      }
    } else {
      val crs = rdd.metadata.crs
      val layout = rdd.metadata.layout
      val tileLayout = rdd.metadata.layout.tileLayout
      // Avoid capturing instantiated Transform in closure because its not Serializable
      lazy val transform = Transform(crs, destCrs)

      val bufferedTiles =
        BufferTilesRDD(
          layer = rdd,
          includeKey = rdd.metadata.bounds.includes(_: K),
          getBufferSizes = { key: K =>
            val extent = key.getComponent[SpatialKey].extent(layout)
            val srcRE = RasterExtent(extent, tileLayout.tileCols, tileLayout.tileRows)
            val dstRE = ReprojectRasterExtent(srcRE, transform)

            // Reproject the extent back into the original CRS,
            // to determine how many border pixels we need.
            // Pad by one extra pixel.
            val e = dstRE.extent.reproject(destCrs, crs)
            val gb = srcRE.gridBoundsFor(e, clamp = false)
            BufferSizes(
              left   = 1 + (if(gb.colMin < 0) -gb.colMin else 0),
              right  = 1 + (if(gb.colMax >= srcRE.cols) gb.colMax - (srcRE.cols - 1) else 0),
              top    = 1 + (if(gb.rowMin < 0) -gb.rowMin else 0),
              bottom = 1 + (if(gb.rowMax >= srcRE.rows) gb.rowMax - (srcRE.rows - 1) else 0)
            )
          })

      apply(bufferedTiles, rdd.metadata, destCrs, targetLayout, options, partitioner = partitioner)
    }
  }

  /** Reproject this keyed tile RDD, using a constant border size for the operation.
    * @tparam           K                  Key type; requires spatial component.
    * @tparam           V                  Tile type; requires the ability to stitch, crop, reproject, merge, and create.
    *
    * @param            rdd                The keyed tile RDD.
    * @param            destCrs            The CRS to reproject to.
    * @param            targetLayout       The layout scheme to use when re-keying the reprojected layers.
    * @param            bufferSize         Number of pixels to buffer the tile with. The tile will only be buffered by this amount on
    *                                      any side if there is an adjacent, abutting tile to contribute the border pixels.
    * @param            options            Reprojection options.
    * @param            partitioner        Partitioner of the result, defined on the keys of the target layout (not the source layout).
    *                                      If empty, the partitioner of the source tiles is converted to the target layout.
    *
    * @return           The new zoom level and the reprojected keyed tile RDD.
    *
    * @note             This is faster than computing the correct border size per key, so if you know that a specific border size will be sufficient
    *                   to be accurate, e.g. if the CRS's are not very different and so the rasters will not skew heavily, then this method can be used
    *                   for performance benefit.
    */
  def apply[
    K: SpatialComponent: Boundable: ClassTag,
    V <: CellGrid[Int]: ClassTag: RasterRegionReproject: Stitcher: * => CropMethods[V]: * => TileMergeMethods[V]: * => TilePrototypeMethods[V]
  ](
    rdd: RDD[(K, V)] with Metadata[TileLayerMetadata[K]],
    destCrs: CRS,
    targetLayout: Either[LayoutScheme, LayoutDefinition],
    bufferSize: Int,
    options: Options,
    partitioner: Option[Partitioner]
  ): (Int, RDD[(K, V)] with Metadata[TileLayerMetadata[K]]) =
    if(bufferSize == 0) {
      val fakeBuffers: RDD[(K, BufferedTile[V])] = rdd.withContext(_.mapValues { tile: V => BufferedTile(tile, GridBounds(0, 0, tile.cols - 1, tile.rows - 1)) })
      apply(fakeBuffers, rdd.metadata, destCrs, targetLayout, options, partitioner)
    } else
      apply(rdd.bufferTiles(bufferSize), rdd.metadata, destCrs, targetLayout, options, partitioner)

  /** Ratio of the number of target tiles to the number of source tiles covering the same area. */
  private def targetToSourceTileCountRatio(summary: ReprojectSummary, sourceTileLayout: TileLayout,
                                           targetLayout: LayoutDefinition): Double = {
    val sourceTileCount = summary.sourcePixels / (sourceTileLayout.tileCols.toDouble * sourceTileLayout.tileRows)
    val targetTileCount = summary.rescaledPixelCount(targetLayout.cellSize) /
      (targetLayout.tileLayout.tileCols.toDouble * targetLayout.tileLayout.tileRows)
    targetTileCount / sourceTileCount
  }

  /**
   * Clamps negative spatial key coordinates in bounds to 0 (or returns EmptyBounds if maxKey itself is negative).
   * Z-order curve indices (Z2/Z3) encode negative coordinates as large unsigned integers, causing ZRange bounds checks
   * to fail when constructing a SpacePartitioner. Negative target keys are subsequently filtered by callers.
   */
  private[reproject] def clampNegativeSpatialBounds[K: SpatialComponent: Boundable](bounds: Bounds[K]): Bounds[K] = bounds match {
    case KeyBounds(minKey, maxKey) =>
      val minSpatial = minKey.getComponent[SpatialKey]
      val maxSpatial = maxKey.getComponent[SpatialKey]
      if (maxSpatial.col < 0 || maxSpatial.row < 0) EmptyBounds
      else if (minSpatial.col < 0 || minSpatial.row < 0) {
        val clampedMin = minKey.setComponent[SpatialKey](SpatialKey(math.max(0, minSpatial.col), math.max(0, minSpatial.row)))
        KeyBounds(clampedMin, maxKey)
      } else bounds
    case EmptyBounds => EmptyBounds
  }

  /**
   * When downsampling significantly (e.g. 20m to 500m), the number of output tiles is much smaller than the number of
   * input tiles. Keeping the input partition count then results in a lot of (nearly) empty partitions for this and all
   * subsequent stages, see https://github.com/Open-EO/openeo-geotrellis-extensions/issues/508.
   *
   * In that case, a partitioner with fewer partitions that fits the target layout is returned instead. A
   * SpacePartitioner remains a SpacePartitioner with the same index, but on the bounds of the reprojected data, because
   * downstream code relies on it. This only reduces the partitions of dense indices (their count follows the bounds);
   * a sparse index has one partition per region, so it is returned unchanged.
   *
   * The given partitioner is in the target layout already, its keys are not remapped.
   */
  private[reproject] def adaptPartitionerToDownsampling[K: SpatialComponent: Boundable: ClassTag](
    partitioner: Option[Partitioner],
    sourceNumPartitions: Int,
    tileCountRatio: Double,
    targetBounds: Bounds[K]
  ): Option[Partitioner] = {
    val significantDownsampling = !tileCountRatio.isNaN && !tileCountRatio.isInfinite && tileCountRatio < 0.5
    if (!significantDownsampling) return partitioner

    val currentNumPartitions = partitioner.map(_.numPartitions).getOrElse(sourceNumPartitions)
    val proposedNumPartitions = math.max(1, math.ceil(sourceNumPartitions * tileCountRatio).toInt)
    if (currentNumPartitions <= 2 * proposedNumPartitions) return partitioner

    val nonNegativeBounds = clampNegativeSpatialBounds(targetBounds)

    //TODO: check if this still honors the original contract
    val adapted: Partitioner = partitioner match {
      case Some(spacePartitioner: SpacePartitioner[K] @unchecked) =>
        if (nonNegativeBounds.isEmpty) return partitioner
        SpacePartitioner(nonNegativeBounds)(implicitly, implicitly, spacePartitioner.index)
      case _ => new HashPartitioner(proposedNumPartitions)
    }

    if (adapted.numPartitions > 0 && adapted.numPartitions * 2 <= currentNumPartitions) {
      logger.info(s"Downsampling during reproject (target/source tile count ratio: $tileCountRatio): reducing " +
        s"partitions from $currentNumPartitions to ${adapted.numPartitions} (proposed: $proposedNumPartitions)")
      Some(adapted)
    } else partitioner
  }

  /**
   * The keys of the target layout that the tile with the given key in the source layout is reprojected into: the same
   * keys as the tiles that the reprojection produces for it (including negative keys, which callers may filter).
   */
  private[geotrellis] def spatialKeyRemapper(sourceLayout: LayoutDefinition, sourceCrs: CRS,
                                             targetLayout: LayoutDefinition, targetCrs: CRS): SpatialKey => Iterable[SpatialKey] = {
    val maptrans = targetLayout.mapTransform
    key => maptrans.keysForGeometry(ProjectedExtent(key.extent(sourceLayout), sourceCrs).reprojectAsPolygon(targetCrs, 0.05))
  }

  /**
   * Converts a partitioner of the source layout to the target layout: a SpacePartitioner gets its sparse keys remapped
   * (keys with negative coordinates are dropped and logged, they are filtered from the result) and is rebuilt on the
   * target bounds (with negative spatial bounds clamped to 0). Other partitioners are returned as-is.
   *
   * @param indexReductionIncrease number of bits to add to the index reduction of the index, see [[indexReductionIncrease]]
   */
  private[geotrellis] def partitionerToTargetLayout[K: SpatialComponent: Boundable: ClassTag](partitioner: Partitioner,
                                                                                             remapSpatialKey: SpatialKey => Iterable[SpatialKey],
                                                                                             targetBounds: Bounds[K],
                                                                                             indexReductionIncrease: Int = 0): Partitioner = {
    val nonNegativeBounds = clampNegativeSpatialBounds(targetBounds)
    partitioner match {
      case spacePartitioner: SpacePartitioner[K @unchecked] if nonNegativeBounds.nonEmpty =>
        val negativeKeys = scala.collection.mutable.Set[SpatialKey]()
        val remapNonNegative: SpatialKey => Iterable[SpatialKey] = key => {
          val (nonNegative, negative) = remapSpatialKey(key).partition(k => k.col >= 0 && k.row >= 0)
          negativeKeys ++= negative
          nonNegative
        }
        val targetIndex = retargetPartitionerIndex(spacePartitioner.index, remapNonNegative, indexReductionIncrease)
        if (negativeKeys.nonEmpty) {
          logger.warn(s"Dropping ${negativeKeys.size} target keys with negative coordinates (e.g. ${negativeKeys.head}) from " +
            s"the keys of ${spacePartitioner.index}; their tiles are filtered from the result")
        }
        val adapted = SpacePartitioner(nonNegativeBounds)(implicitly, implicitly, targetIndex)
        if (adapted.numPartitions > 0) adapted else spacePartitioner
      case other => other
    }
  }

  /**
   * Upsampling multiplies the number of tiles, so the Z-curve index of a target key is larger by about log2(ratio) bits.
   * Increasing the index reduction by that many bits keeps a region of the index covering the same area, so the number
   * of partitions stays in the order of the source partitioner instead of growing with the tile count.
   */
  private[geotrellis] def indexReductionIncrease(tileCountRatio: Double): Int =
    if (tileCountRatio.isNaN || tileCountRatio.isInfinite || tileCountRatio <= 1.0) 0
    else math.ceil(math.log(tileCountRatio) / math.log(2)).toInt

  /** Sparse indices refer to keys in the source layout; map them to the target layout. */
  private[geotrellis] def retargetPartitionerIndex[K](index: PartitionerIndex[K],
                                                      remapSpatialKey: SpatialKey => Iterable[SpatialKey],
                                                      indexReductionIncrease: Int = 0): PartitionerIndex[K] = {
    def remapSpaceTimeKeys(keys: Array[SpaceTimeKey]): Array[SpaceTimeKey] = {
      val remappedSpatialKeys = keys.map(_.spatialKey).distinct.map(k => k -> remapSpatialKey(k)).toMap
      keys.flatMap(key => remappedSpatialKeys(key.spatialKey).map(SpaceTimeKey(_, key.time))).distinct
    }

    def remapSpatialKeys(keys: Array[SpatialKey]): Array[SpatialKey] = keys.flatMap(remapSpatialKey).distinct

    val targetIndex: PartitionerIndex[_] = index match {
      case sparse: SparseSpaceTimePartitioner =>
        val reduction = sparse.indexReduction + indexReductionIncrease
        sparse.theKeys match {
          case Some(keys) =>
            val targetKeys = remapSpaceTimeKeys(keys)
            val indices = targetKeys.map(SparseSpaceTimePartitioner.toIndex(_, reduction)).distinct.sorted
            new SparseSpaceTimePartitioner(indices, reduction, Some(targetKeys))
          case None => new ConfigurableSpaceTimePartitioner(reduction)
        }
      case sparse: SparseSpaceOnlyPartitioner =>
        val reduction = sparse.indexReduction + indexReductionIncrease
        sparse.theKeys match {
          case Some(keys) =>
            val targetKeys = remapSpaceTimeKeys(keys)
            val indices = targetKeys.map(SparseSpaceOnlyPartitioner.toIndex(_, reduction)).distinct.sorted
            new SparseSpaceOnlyPartitioner(indices, reduction, Some(targetKeys))
          case None => new ConfigurableSpaceTimePartitioner(reduction)
        }
      case sparse: SparseSpatialPartitioner =>
        val reduction = sparse.indexReduction + indexReductionIncrease
        sparse.theKeys match {
          case Some(keys) =>
            val targetKeys = remapSpatialKeys(keys)
            val indices = targetKeys.map(SparseSpaceOnlyPartitioner.toIndex(_, reduction)).distinct.sorted
            new SparseSpatialPartitioner(indices, reduction, Some(targetKeys))
          case None => new ConfigurableSpatialPartitionerReduceZ(reduction)
        }
      case configurable: ConfigurableSpaceTimePartitioner =>
        new ConfigurableSpaceTimePartitioner(configurable.indexReduction + indexReductionIncrease, configurable.keyIndex)
      case configurable: ConfigurableSpatialPartitioner =>
        // shifts each axis instead of the Z value (a region covers 4^r tiles), so half the bits keep the partition count
        new ConfigurableSpatialPartitioner(configurable.indexReduction + (indexReductionIncrease + 1) / 2)
      case configurable: ConfigurableSpatialPartitionerReduceZ =>
        new ConfigurableSpatialPartitionerReduceZ(configurable.indexReduction + indexReductionIncrease)
      case byTile: ByTileSpacetimePartitioner => new ByTileSpacetimePartitioner(byTile.theKeys.map(remapSpatialKeys), byTile.indexReduction)
      case boundsBased => boundsBased // derives its partitions from the (target) bounds
    }

    targetIndex.asInstanceOf[PartitionerIndex[K]]
  }


  /** Match pixel resolution between two layouts in different projections such that
    * cell size in target projection and layout matches the most resolute tile.
    *
    * Note: that the ammount of pixel resolution distortion during the reprojection
    * depends on the location of the extent being reprojeected.
    */
  private
  def matchReprojectRasterExtent(
    src: CRS, dst: CRS,
    layout: LayoutDefinition,
    keyBounds: Option[KeyBounds[SpatialKey]]
  )(implicit sc: SparkContext): ReprojectSummary = {
    // Bounds of tiles we need to examine
    val bounds: GridBounds[Int] = keyBounds match {
      case Some(kb) =>
        kb.toGridBounds()
      case None =>
        GridBounds(0, 0, layout.layoutCols, layout.layoutRows)
    }

    val mapTransform = layout.mapTransform
    val getRasterExtent: (Int, Int) => RasterExtent = { (col, row) =>
      RasterExtent(mapTransform(col, row), layout.tileCols, layout.tileRows)
    }

    val chunks = bounds.split(512, 512).toVector
    sc.parallelize(chunks, chunks.length)
      .map { boundsChunk =>
        import scala.concurrent._
        import ExecutionContext.Implicits.global
        import scala.concurrent.duration._

        val splitWork: Iterator[Future[ReprojectSummary]] =
          boundsChunk.split(128,128) // large enough to be worth a Future
            .map { subChunk =>
              Future {
                // Proj4Transform is not thread safe
                val transform = Proj4Transform(src, dst)
                subChunk.coordsIter
                  .map { case (col, row) =>
                    val source = getRasterExtent(col, row)
                    val target = ReprojectRasterExtent(source, transform)
                    ReprojectSummary(
                      sourcePixels = source.size,
                      pixels = target.size,
                      extent = target.extent,
                      cellSize = target.cellSize
                    )
                  }
                  .reduce(_ combine _)
              }
            }

        Await
          .result(Future.sequence(splitWork), Duration.Inf)
          .reduce(_ combine _)
      }
      .reduce(_ combine _)
  }

  private case class ReprojectSummary(
    sourcePixels: Double,
    pixels: Double,
    extent: Extent,
    cellSize: CellSize
  ) {
    /** Combine summary and project pixel counts to highest resolution */
    def combine(other: ReprojectSummary): ReprojectSummary = {
      if (cellSize.resolution <= other.cellSize.resolution)
        ReprojectSummary(
          sourcePixels + other.sourcePixels,
          pixels + other.rescaledPixelCount(cellSize),
          extent combine other.extent,
          cellSize)
      else
        ReprojectSummary(
          sourcePixels + other.sourcePixels,
          rescaledPixelCount(other.cellSize) + other.pixels,
          extent combine other.extent,
          other.cellSize)
    }

    /** How many pixels were added in reproject */
    def pixelRatio: Double = pixels / sourcePixels

    def rescaledPixelRatio(target: CellSize): Double =
      rescaledPixelCount(target) / sourcePixels

    /** How many pixels would it take to cover the same area in different cellSize? */
    def rescaledPixelCount(target: CellSize): Double = {
      val CellSize(w0, h0) = cellSize
      val CellSize(w1, h1) = target
      pixels * (w0 * h0) / (w1 * h1)
    }
  }
}
