package org.openeo.geotrelliscommon

import geotrellis.layer.{Boundable, Bounds, FloatingLayoutScheme, KeyBounds, LayoutDefinition, LayoutLevel, LayoutScheme, Metadata, SpaceTimeKey, SpatialComponent, TileLayerMetadata, ZoomedLayoutScheme}
import geotrellis.proj4.CRS
import geotrellis.raster.{CellSize, CellType, MultibandTile, NODATA, doubleNODATA, isData}
import geotrellis.spark.join.SpatialJoin
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.{MultibandTileLayerRDD, _}
import geotrellis.util.GetComponent
import geotrellis.vector.{Extent, MultiPolygon, ProjectedExtent}
import org.apache.spark.Partitioner
import org.apache.spark.rdd.{CoGroupedRDD, RDD, ShuffledRDD}
import org.locationtech.sfcurve.zorder.Z2
import org.openeo.geotrelliscommon.zcurve.SfCurveZSpaceTimeKeyIndex
import org.slf4j.LoggerFactory

import java.time.ZonedDateTime
import scala.collection.immutable.ArraySeq
import scala.reflect.ClassTag
import scala.util.control.Breaks.{break, breakable}

object DatacubeSupport {

  private val logger = LoggerFactory.getLogger(classOf[OpenEORasterCubeMetadata])

  val MIN_OPTIMIZED_TILE_SIZE = 128
  val DEFAULT_BY_TILE_TARGET_PARTITION_SIZE_IN_MB: Double = 64.0
  val MAX_BY_TILE_INDEX_REDUCTION: Int = 6
  val DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT: Int = 10

  /**
   * Find best CRS, can be location dependent (UTM)
   *
   * @param boundingBox
   * @return
   */
  def bestCRS(boundingBox: ProjectedExtent, layoutScheme: LayoutScheme): CRS = {
    layoutScheme match {
      case scheme: ZoomedLayoutScheme => scheme.crs
      case scheme: FloatingLayoutScheme => boundingBox.crs //TODO determine native CRS based on collection metadata, not bbox?
    }
  }

  def targetBoundingBox(boundingBox: ProjectedExtent, layoutScheme: LayoutScheme) = {
    val crs = DatacubeSupport.bestCRS(boundingBox, layoutScheme)
    val reprojectedBoundingBox = ProjectedExtent(boundingBox.reproject(crs), crs)
    reprojectedBoundingBox
  }

  // note: make sure to express boundingBox and maxSpatialResolution in the same units
  def getLayout(layoutScheme: LayoutScheme, boundingBox: ProjectedExtent, zoom: Int, maxSpatialResolution: CellSize, globalBounds: Option[ProjectedExtent] = Option.empty, multiple_polygons_flag: Boolean = false) = {
    val LayoutLevel(_, worldLayout) = layoutScheme match {
      case scheme: ZoomedLayoutScheme => scheme.levelForZoom(zoom)
      case scheme: FloatingLayoutScheme => {
        //Giving the layout a deterministic extent simplifies merging of data with spatial partitioner
        val layoutExtent: Extent = {
          val p = boundingBox.crs.proj4jCrs.getProjection
          globalBounds match {
            case Some(inputBounds) =>
              var reprojected: Extent =
                if (!inputBounds.extent.isEmpty) {
                  inputBounds.reprojectAsPolygon(boundingBox.crs).getEnvelopeInternal
                } else {
                  inputBounds.reproject(boundingBox.crs)
                }

              if (!reprojected.covers(boundingBox.extent)) {
                logger.warn(f"Trying to construct a datacube with a bounds ${boundingBox.extent} that is not entirely inside the global bounds: ${reprojected}. ")
                reprojected = reprojected.expandToInclude(boundingBox.extent)
              }
              val x = maxSpatialResolution.width
              val y = maxSpatialResolution.height
              if (p.getName == "utm" && x < 100 && y < 100) {
                // TODO: This statement is mostly for Sentinel-2. Can we remove this if-branch?
                //this forces utm projection to always round to 10m, which is fine for sentinel-2, but perhaps not generally desired?
                Extent(x * Math.floor(reprojected.xmin / x), y * Math.floor(reprojected.ymin / y), x * Math.ceil(reprojected.xmax / x), y * Math.ceil(reprojected.ymax / y))
              } else {
                if (reprojected.width < maxSpatialResolution.width || reprojected.height < maxSpatialResolution.height) {
                  Extent(reprojected.xmin, reprojected.ymin, Math.max(reprojected.xmax, reprojected.xmin + maxSpatialResolution.width), Math.max(reprojected.ymax, reprojected.ymin + maxSpatialResolution.height))
                } else {
                  reprojected
                }
              }

            case None =>
              if (p.getName == "utm") {
                //for utm, we return an extent that goes beyond the utm zone bounds, to avoid negative spatial keys
                if (p.getSouthernHemisphere)
                  //official extent: Extent(166021.4431, 1116915.0440, 833978.5569, 10000000.0000) -> round to 10m + extend
                  Extent(0.0, 1000000.0, 833970.0 + 100000.0, 10000000.0000 + 100000.0)
                else {
                  //official extent: Extent(166021.4431, 0.0000, 833978.5569, 9329005.1825) -> round to 10m + extend
                  Extent(0.0, -1000000.0000, 833970.0 + 100000.0, 9329000.0 + 100000.0)
                }
              } else {
                val extent = boundingBox.extent
                if (extent.width < maxSpatialResolution.width || extent.height < maxSpatialResolution.height) {
                  Extent(extent.xmin, extent.ymin, Math.max(extent.xmax, extent.xmin + maxSpatialResolution.width), Math.max(extent.ymax, extent.ymin + maxSpatialResolution.height))
                } else {
                  extent
                }
              }
          }

        }

        scheme.levelFor(layoutExtent, maxSpatialResolution)
      }
    }
    worldLayout
  }

  def layerMetadata(boundingBox: ProjectedExtent, from: ZonedDateTime, to: ZonedDateTime, zoom: Int, cellType: CellType,
                    layoutScheme: LayoutScheme, maxSpatialResoluton: CellSize, globalBounds: Option[ProjectedExtent] = Option.empty, multiple_polygons_flag: Boolean = false) = {

    val worldLayout: LayoutDefinition = DatacubeSupport.getLayout(layoutScheme, boundingBox, zoom, maxSpatialResoluton, globalBounds = globalBounds, multiple_polygons_flag = multiple_polygons_flag)

    val reprojectedBoundingBox: ProjectedExtent = DatacubeSupport.targetBoundingBox(boundingBox, layoutScheme)

    val metadata: TileLayerMetadata[SpaceTimeKey] = tileLayerMetadata(worldLayout, reprojectedBoundingBox, from, to, cellType)
    metadata
  }

  def tileLayerMetadata(layout: LayoutDefinition, projectedExtent: ProjectedExtent, from: ZonedDateTime, to: ZonedDateTime, cellType: CellType): TileLayerMetadata[SpaceTimeKey] = {
    val gridBounds = layout.mapTransform.extentToBounds(projectedExtent.extent)

    TileLayerMetadata(
      cellType,
      layout,
      projectedExtent.extent,
      projectedExtent.crs,
      KeyBounds(SpaceTimeKey(gridBounds.colMin, gridBounds.rowMin, from), SpaceTimeKey(gridBounds.colMax, gridBounds.rowMax, to))
    )
  }

  def optimizeChunkSize(metadata: TileLayerMetadata[SpaceTimeKey], polygons: Array[MultiPolygon], datacubeParams: Option[DataCubeParameters], spatialKeyCount: Long) = {
    val criterium = {
      if (polygons.length > 1) {
        spatialKeyCount <= 1.1 * polygons.length
      } else {
        metadata.extent.width < metadata.layout.extent.width / 2.0 || metadata.extent.height < metadata.layout.extent.height / 2.0
      }
    }
    val newTileSize = metadata.tileRows / 2
    // focal operations (e.g. apply_kernel) only buffer a tile with its direct neighbours, so tiles should not get smaller than the pixel buffer
    val pixelBuffer = datacubeParams.map(p => math.max(p.pixelBufferX, p.pixelBufferY)).getOrElse(0.0)
    // smaller tiles change which pixels outside the requested geometry and which fully masked dates end up in the result
    if (datacubeParams.exists(p => !p.fixedLayout && p.layoutScheme != "ZoomedLayoutScheme") && criterium && newTileSize >= DatacubeSupport.MIN_OPTIMIZED_TILE_SIZE && newTileSize >= pixelBuffer) {
      //it seems that polygons fit entirely within chunks, so chunks are too large
      logger.info(s"${metadata} resulted in ${spatialKeyCount} for ${polygons.length} polygons, trying to reduce tile size to $newTileSize.")
      val newLayout = LayoutDefinition(metadata, newTileSize)

      //spatialKeyCount = requiredSpatialKeys.map(_._1).countApproxDistinct()
      val gridBounds = newLayout.mapTransform.extentToBounds(metadata.extent)
      Some(metadata.copy(layout = newLayout, bounds = KeyBounds(SpaceTimeKey(gridBounds.colMin, gridBounds.rowMin, metadata.bounds.get.minKey.time), SpaceTimeKey(gridBounds.colMax, gridBounds.rowMax, metadata.bounds.get.maxKey.time))))
    } else {
      None
    }
  }


  def computeReductionForTileSize(tileCols: Int, tileRows: Int, cellTypeBits: Int, bandCount: Int, maxPartitionSizeMb: Int = 512): Int = {
    val bytesPerCell = cellTypeBits / 8
    val bytesPerKey = bandCount.toLong * bytesPerCell * tileRows * tileCols

    logger.debug(f"Memory needed per key: ${bytesPerKey}B ($bandCount*$tileCols*$tileRows*$bytesPerCell)")
    val maxPartitionBytes: Long = 1024L * 1024L * maxPartitionSizeMb
    logger.debug(f"Memory available for data: ${maxPartitionBytes}B")
    val reduction = math.max((math.log(maxPartitionBytes.toDouble) - math.log(bytesPerKey.toDouble)) / math.log(2), 0.0).floor.toInt
    logger.debug(f"Proposed reduction: $reduction")
    reduction
  }

  private def computeReduction(datacubeParams: Option[DataCubeParameters], metadata: TileLayerMetadata[SpaceTimeKey], bandCount: Int): Int = {
    val maxPartitionSizeMb = datacubeParams.map(_.maxPartitionSize).getOrElse(Option.empty).getOrElse(512)
    computeReductionForTileSize(metadata.layout.tileLayout.tileCols, metadata.layout.tileLayout.tileRows, metadata.cellType.bits, bandCount, maxPartitionSizeMb)
  }

  /**
   * Computes a conservative Z2 `indexReduction` for [[ByTileSpacetimePartitioner]] when partitioning a dense cube
   * spatially across all timestamps without a sparse key list. Groups multiple spatial tiles per partition (up to
   * `2^MAX_BY_TILE_INDEX_REDUCTION`) while bounding worst-case per-partition memory to `targetPartitionSizeInMb`
   * so downstream temporal operations (`mapPartitions(_.toSeq.groupBy(...))`) avoid both OOM and tiny tasks.
   */
  def computeByTileIndexReduction(
    metadata: TileLayerMetadata[SpaceTimeKey],
    bandCount: Int,
    targetPartitionSizeInMb: Double = DEFAULT_BY_TILE_TARGET_PARTITION_SIZE_IN_MB
  ): Int = {
    val tileSizeInMb = (bandCount.toDouble * metadata.tileLayout.tileSize * metadata.cellType.bytes) / (1024 * 1024)
    if (tileSizeInMb <= 0.0) {
      0
    } else {
      val estimatedInstantsPerKey: Double = metadata.bounds match {
        case KeyBounds(minKey, maxKey) =>
          val minTime = minKey.time
          val maxTime = maxKey.time
          val days = math.max(1L, java.time.Duration.between(minTime, maxTime).toDays + 1L)
          val subDaily = minTime.getHour != 0 || minTime.getMinute != 0 || minTime.getSecond != 0 ||
            maxTime.getHour != 0 || maxTime.getMinute != 0 || maxTime.getSecond != 0
          if (subDaily) days.toDouble * 24.0 else days.toDouble
        case _ =>
          DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT.toDouble
      }
      val maxSpatialKeysPerPartition = targetPartitionSizeInMb / (tileSizeInMb * estimatedInstantsPerKey)
      if (maxSpatialKeysPerPartition < 2.0) 0
      else math.min((math.log(maxSpatialKeysPerPartition) / math.log(2)).toInt, MAX_BY_TILE_INDEX_REDUCTION)
    }
  }

  def createPartitioner(datacubeParams: Option[DataCubeParameters], requiredSpacetimeKeys: RDD[SpaceTimeKey],  metadata: TileLayerMetadata[SpaceTimeKey], bandCount: Int = 6): Some[SpacePartitioner[SpaceTimeKey]] = {
    // The sparse partitioner will split the final RDD into a single partition for every SpaceTimeKey.

    val explicitReduction: Option[Int] = datacubeParams.flatMap(_.partitionerIndexReduction)
    val reduction: Int = explicitReduction.getOrElse(computeReduction(datacubeParams, metadata, bandCount))
    val isSpatialOnly: Boolean = datacubeParams.exists(p => p.partitionerTemporalResolution != "ByDay" && p.partitionerTemporalResolution != "ByMonth")
    val byTileTargetMb: Double = datacubeParams.flatMap(_.maxPartitionSize).map(_.toDouble).getOrElse(DEFAULT_BY_TILE_TARGET_PARTITION_SIZE_IN_MB)
    logger.debug(f"Partitioning with index reduction: $reduction")
    val partitionerIndex: PartitionerIndex[SpaceTimeKey] = {
      val cached = requiredSpacetimeKeys // Caching seems to lead to memory leak
      val spatialBounds = metadata.bounds.get.toSpatial
      val maxKeys = (spatialBounds.maxKey.col - spatialBounds.minKey.col + 1) * (spatialBounds.maxKey.row - spatialBounds.minKey.row + 1)

      if (maxKeys > 4) {

        if (datacubeParams.exists(_.partitionerTemporalResolution == "ByMonth")) {
          new ConfigurableSpaceTimePartitioner(reduction, SfCurveZSpaceTimeKeyIndex.byMonth(null))
        } else {
          val spatialCount = cached.map(_.spatialKey).countApproxDistinct()
          val isSparse: Boolean = spatialCount < 0.5 * maxKeys
          logger.info(s"Datacube is sparse: $isSparse, requiring $spatialCount keys out of $maxKeys. ")
          if (isSparse) {
            val keys = cached.distinct().collect()

            if (isSpatialOnly) {
              val (spatialOnlyReduction, indices) = explicitReduction match {
                case Some(r) =>
                  (r, keys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = r)).distinct.sorted)
                case None =>
                  optimalSpatialOnlyReductionForSparseKeys(
                    ArraySeq.unsafeWrapArray(keys),
                    byTileTargetMb.toInt,
                    metadata.tileCols * metadata.tileRows,
                    metadata.cellType.bits,
                    bandCount
                  )
              }
              new SparseSpaceOnlyPartitioner(indices, spatialOnlyReduction, theKeys = Some(keys))
            } else if (keys.length < 40) {
              val indices = keys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = reduction)).distinct.sorted
              new SparseSpaceOnlyPartitioner(indices, reduction, theKeys = Some(keys))
            } else {
              val (indexReduction, indices) = optimalReductionForSparseKeys(ArraySeq.unsafeWrapArray(keys), datacubeParams.flatMap(_.maxPartitionSize).getOrElse(64), metadata.tileCols * metadata.tileRows, metadata.cellType.bits, bandCount)
              new SparseSpaceTimePartitioner(indices, indexReduction, theKeys = Some(keys))
            }
          } else {
            if (isSpatialOnly) {
              val byTileReduction = explicitReduction.getOrElse(computeByTileIndexReduction(metadata, bandCount, byTileTargetMb))
              new ByTileSpacetimePartitioner(indexReduction = byTileReduction)
            } else {
              new ConfigurableSpaceTimePartitioner(reduction)
            }
          }
        }

      } else if (isSpatialOnly) {
        val byTileReduction = explicitReduction.getOrElse(computeByTileIndexReduction(metadata, bandCount, byTileTargetMb))
        new ByTileSpacetimePartitioner(indexReduction = byTileReduction)
      } else {
        new ConfigurableSpaceTimePartitioner(reduction)
      }


    }
    Some(SpacePartitioner(metadata.bounds)(SpaceTimeKey.Boundable,
      ClassTag(classOf[SpaceTimeKey]), partitionerIndex))
  }


  /** Pairs every tile of the datacube with the tile of the mask of the same key, preserving the partitioner of the datacube. */
  private def cogroupWithMask[K: Boundable : ClassTag, M: GetComponent[*, Bounds[K]]](datacube: RDD[(K, MultibandTile)],
                                                       mask: RDD[(K, MultibandTile)] with Metadata[M],
                                                       part: SpacePartitioner[K],
                                                       keepKeysWithoutMask: Boolean): RDD[(K, (MultibandTile, Option[MultibandTile]))] = {
    // not part(mask): that drops the mask keys that part doesn't contain, while the datacube can have such keys
    val partitionedMask: RDD[(K, MultibandTile)] =
      if (mask.partitioner.exists(_ eq part)) mask else new ShuffledRDD[K, MultibandTile, MultibandTile](mask, part)
    new CoGroupedRDD[K](List(datacube, partitionedMask), part)
      .flatMapValues { case Array(l, r) =>
        if (l.isEmpty) {
          Iterator.empty
        } else if (r.isEmpty) {
          if (keepKeysWithoutMask) for (v <- l.iterator) yield (v, None) else Iterator.empty
        } else {
          for (v <- l.iterator; w <- r.iterator) yield (v, Some(w))
        }
      }.asInstanceOf[RDD[(K, (MultibandTile, Option[MultibandTile]))]]
  }

  def rasterMaskGeneric[K: Boundable : PartitionerIndex : ClassTag, M: GetComponent[*, Bounds[K]]]
                       (datacube: RDD[(K, MultibandTile)] with Metadata[M],
                        mask: RDD[(K, MultibandTile)] with Metadata[M],
                        replacement: java.lang.Double,
                        ignoreKeysWithoutMask: Boolean = false,
                       ): RDD[(K, MultibandTile)] with Metadata[M] = {
    val maybeSpacePartitioner: Option[SpacePartitioner[K]] = datacube.partitioner.collect {
      case part: SpacePartitioner[K @unchecked] => part
    }
    val joined = if (ignoreKeysWithoutMask) {
      //inner join, try to preserve partitioner
      val tmpRdd: RDD[(K, (MultibandTile, Option[MultibandTile]))] = maybeSpacePartitioner match {
        case Some(part) => cogroupWithMask(datacube, mask, part, keepKeysWithoutMask = false)
        case None => SpatialJoin.join(datacube, mask).mapValues(v => (v._1, Option(v._2)))
      }

      ContextRDD(tmpRdd, datacube.metadata)
    } else {
      maybeSpacePartitioner match {
        // SpatialJoin would repartition the datacube with the default partitioner index, losing the (sparse) index of the datacube
        case Some(part) => ContextRDD(cogroupWithMask(datacube, mask, part, keepKeysWithoutMask = true), datacube.metadata)
        case None => SpatialJoin.leftOuterJoin(datacube, mask)
      }
    }
    val replacementInt: Int = if (replacement == null) NODATA else replacement.intValue()
    val replacementDouble: Double = if (replacement == null) doubleNODATA else replacement
    val masked = joined.mapValues(t => {
      val dataTile = t._1
      if (!t._2.isEmpty) {
        val maskTile = t._2.get
        var maskIndex = 0
        dataTile.mapBands((index, tile) => {
          if (dataTile.bandCount == maskTile.bandCount) {
            maskIndex = index
          }
          //tile has to be 'mutable', for instant ConstantTile implements dualCombine, but not correctly converting celltype!!
          tile.mutable.dualCombine(maskTile.band(maskIndex))((v1, v2) => if (v2 != 0 && isData(v1)) replacementInt else v1)((v1, v2) => if (v2 != 0.0 && isData(v1)) replacementDouble else v1)
        })

      } else {
        dataTile
      }

    })

    new ContextRDD(masked, datacube.metadata)
  }

  def applyDataMask(datacubeParams: Option[DataCubeParameters],
                    rdd: RDD[(SpaceTimeKey, MultibandTile)],
                    metadata: TileLayerMetadata[SpaceTimeKey],
                    pixelwiseMasking: Boolean = false,
                   )(implicit vt: ClassTag[MultibandTile]): RDD[(SpaceTimeKey, MultibandTile)] = {
    datacubeParams.flatMap(_.maskingCube) match {
      case Some(rawMask: RDD[_] with Metadata[_]) =>
        rawMask.metadata match {
          case maskMeta: TileLayerMetadata[_] if maskMeta.bounds.get.minKey.isInstanceOf[SpaceTimeKey] =>
            val spacetimeMask = rawMask.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]]
            if (logger.isDebugEnabled) {
              logger.debug(s"Spacetime mask is used to reduce input.")
            }

            val partitioner = rdd.partitioner
            val filtered = prepareMask(spacetimeMask, metadata, partitioner)

            if (pixelwiseMasking) {
              val spacetimeDataContextRDD = ContextRDD(rdd, metadata)
              // maskingCube is only set from Python when replacement is not defined
              rasterMaskGeneric(spacetimeDataContextRDD, filtered, null, ignoreKeysWithoutMask = true)
            } else {
              rdd.join(filtered).mapValues(_._1)
            }
          case _ => rdd
        }
      case _ => rdd
    }
  }

  def prepareMask(spacetimeMask: MultibandTileLayerRDD[SpaceTimeKey], metadata: TileLayerMetadata[SpaceTimeKey], partitioner: Option[Partitioner]): ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = {
    val alignedMask: MultibandTileLayerRDD[SpaceTimeKey] =
      if (spacetimeMask.metadata.crs.equals(metadata.crs) && spacetimeMask.metadata.layout.equals(metadata.layout)) {
        spacetimeMask
      } else {
        logger.debug(s"mask: automatically resampling mask to match datacube: ${spacetimeMask.metadata}")
        spacetimeMask.reproject(metadata.crs, metadata.layout, 16, partitioner)._2
      }

    val keyBounds = metadata.bounds.get
    // retain only tiles where there is at least one valid pixel (mask value == 0), others will be fully removed
    val filtered = alignedMask.withContext {
      _.filter(t => {
        keyBounds.includes(t._1) && t._2.band(0).toArray().contains(0)
      })
    }
    filtered
  }

  def maybePartitionerIndex[K: SpatialComponent : ClassTag](datacube: MultibandTileLayerRDD[K]): Option[PartitionerIndex[K]] = {
    datacube.partitioner match {
      case Some(sp: SpacePartitioner[_]) => Some(sp.asInstanceOf[SpacePartitioner[K]].index)
      case _ => Option.empty[PartitionerIndex[K]]
    }
  }

  def optimalReductionForSparseKeys(sparseKeys: Seq[SpaceTimeKey], maxPartitionSizeInMb: Int, tileSize: Int, cellTypeBits: Int, bandCount: Int): (Int, Array[BigInt]) = {
    val tileSizeInMb: Double = (bandCount * tileSize * cellTypeBits).toDouble / (8 * 1024 * 1024)
    val maxRecordsPerPartition: Double = math.min(math.min(maxPartitionSizeInMb / tileSizeInMb, 2048), sparseKeys.length)
    logger.debug(s"Computing optimal reduction for maxPartitionSizeInMb $maxPartitionSizeInMb, size of the tile $tileSizeInMb MB, bits of cell type $cellTypeBits , max records: $maxRecordsPerPartition.")
    var indexReduction = math.max(math.ceil(math.log(maxRecordsPerPartition) / math.log(2)).toInt - 1, 1)

    def computeIndices(cartesian: Seq[SpaceTimeKey], indexReduction: Int): (Array[BigInt], Int) = {

      val allIndices = cartesian.map(k => SparseSpaceTimePartitioner.toIndex(k, indexReduction = indexReduction))
      val counts = allIndices.groupBy(identity).view.mapValues(_.size).toMap
      val indices = counts.keys.toArray
      (indices, counts.values.max)
    }

    var indices: Array[BigInt] = null
    var maxCount = 0

    breakable {
      while (true) {
        indexReduction += 1
        val (newIndices, newMaxCount) = computeIndices(sparseKeys, indexReduction)

        if (indices == null || newMaxCount < maxRecordsPerPartition) {
          indices = newIndices
          maxCount = newMaxCount
        } else {
          indexReduction -= 1
          break()
        }
      }
    }
    (indexReduction, indices.sorted)
  }

  /**
   * Finds the largest Z2 `indexReduction` for [[SparseSpaceOnlyPartitioner]] that keeps every partition's total
   * `SpaceTimeKey` record count (across all timestamps of the grouped spatial keys) within `maxPartitionSizeInMb`
   * (and at most 2,048 records), while falling back to `indexReduction = 0` (one spatial key per partition) if a
   * single spatial key's time series already exceeds the budget.
   */
  def optimalSpatialOnlyReductionForSparseKeys(
    sparseKeys: Seq[SpaceTimeKey],
    maxPartitionSizeInMb: Int,
    tileSize: Int,
    cellTypeBits: Int,
    bandCount: Int
  ): (Int, Array[BigInt]) = {
    if (sparseKeys.isEmpty) {
      return (0, Array.empty[BigInt])
    }
    val tileSizeInMb: Double = (bandCount.toLong * tileSize * cellTypeBits).toDouble / (8L * 1024L * 1024L)
    val maxRecordsPerPartition: Double =
      if (tileSizeInMb <= 0.0) 2048.0
      else math.min(maxPartitionSizeInMb / tileSizeInMb, 2048.0)

    val spatialZCounts: Array[(Long, Int)] = sparseKeys
      .groupBy(_.spatialKey)
      .iterator
      .map { case (spatialKey, keysForTile) => (Z2(spatialKey.col, spatialKey.row).z, keysForTile.size) }
      .toArray

    def groupAt(indexReduction: Int): (Array[BigInt], Int) = {
      val counts = scala.collection.mutable.HashMap.empty[Long, Int]
      var maxCount = 0
      var i = 0
      while (i < spatialZCounts.length) {
        val (z, count) = spatialZCounts(i)
        val bucket = z >> indexReduction
        val updated = counts.getOrElse(bucket, 0) + count
        counts.update(bucket, updated)
        if (updated > maxCount) maxCount = updated
        i += 1
      }
      (counts.keysIterator.map(BigInt(_)).toArray, maxCount)
    }

    var indexReduction = 0
    var (indices, _) = groupAt(0)
    while (indices.length > 1 && indexReduction < 62) {
      val nextReduction = indexReduction + 1
      val (nextIndices, nextMaxCount) = groupAt(nextReduction)
      if (nextMaxCount <= maxRecordsPerPartition) {
        indexReduction = nextReduction
        indices = nextIndices
      } else {
        return (indexReduction, indices.sorted)
      }
    }
    (indexReduction, indices.sorted)
  }

  def maybeBandLabels[K](cube: RDD[(K, MultibandTile)]): Option[Seq[String]] = cube match {
    case openEOCube: OpenEORasterCube[_] if openEOCube.openEOMetadata.bandCount > 0 =>
      Some(openEOCube.openEOMetadata.bands)
    case _ =>
      None
  }
}
