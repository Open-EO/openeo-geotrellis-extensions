package org.openeo.geotrellis.layers

import geotrellis.layer.{LayoutDefinition, LayoutTileSource, Metadata, SpaceTimeKey, SpatialKey, TileLayerMetadata}
import geotrellis.proj4.CRS
import geotrellis.raster.RasterRegion.GridBoundsRasterRegion
import geotrellis.raster.{CellType, FloatConstantNoDataCellType, FloatConstantTile, GridBounds, MultibandTile, NoNoData, PaddedTile, Raster, RasterRegion, RasterSource, SourceName, Tile}
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD, withGeometryClipToGridMethods}
import geotrellis.vector.{MultiPolygon, ReprojectMutliPolygon}
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.{DoubleCounter, DoubleGauge}
import org.apache.spark.rdd.RDD
import org.apache.spark.util.LongAccumulator
import org.apache.spark.{SparkContext, TaskContext}
import org.locationtech.jts.geom.Geometry
import org.openeo.geotrellis.layers.FileLayerProvider.{applySpatialMask, createPartitioner, megapixelMeter, megapixelPerSecondMeter}
import org.openeo.geotrellis.{EmptyMultibandTile, GeneralUtils, sortableSourceName}
import org.openeo.geotrelliscommon.{BatchJobMetadataTracker, ByKeyPartitioner, CloudFilterStrategy, DataCubeParameters, DatacubeSupport, MaskTileLoader, NoCloudFilterStrategy}
import org.openeo.opensearch.OpenSearchResponses.Feature
import org.slf4j.{Logger, LoggerFactory}

import java.io.IOException
import java.util.concurrent.atomic.AtomicLong
import scala.collection.parallel.CollectionsHaveToParArray
import scala.jdk.CollectionConverters.{IterableHasAsJava, IteratorHasAsScala}

object RasterTileLoader extends RasterTileLoader {

  private val metricsLogger = LoggerFactory.getLogger("org.openeo.geotrellis.layers.RasterTileLoader")

  /**
   * Offset at which a raster, read for a window that may extend beyond its source, has to be placed in that window.
   * Normally the read raster is clipped to the source (smaller than the window), so it is offset by the amount
   * the window sticks out. Some sources return the full window (padded) instead: then no offset is needed,
   * and applying one would make the chunk exceed the tile boundary.
   */
  private[layers] def paddingOffset(windowMin: Long, intersectionMin: Long, windowSize: Long, rasterSize: Int): Int = {
    val offset = math.abs(windowMin - intersectionMin)
    require(offset <= Int.MaxValue, "Computed offsets are outside of RasterBounds")
    if (rasterSize >= windowSize) 0 else offset.toInt
  }

  private[layers] def recordLoadingMetrics(pixelCount: Long, durationNanos: Long, attributes: Attributes,
                                           counter: DoubleCounter, gauge: DoubleGauge): Unit = {
    val megapixels = pixelCount / 1000000.0
    counter.add(megapixels, attributes)
    if (durationNanos > 0) {
      gauge.set(megapixels / (durationNanos / 1e9), attributes)
    } else {
      metricsLogger.warn("Skipping loading speed measurement: non-positive elapsed time")
    }
  }

  /**
   * Merges per-source contributions for one SpaceTimeKey into one tile per absolute output-band position.
   * Products at the same key may group their bands differently (e.g. [0, 1] from one source, [0] from another),
   * so overlapping contributions are merged pixel-wise per band rather than per index group; earlier sources
   * (by sortable source name) take precedence where both have data.
   */
  private[layers] def mergeByOutputBand(contributions: Iterable[(Seq[Int], MultibandTile, SourceName)]): Map[Int, Tile] =
    contributions.toList
      .sortBy { case (_, _, sourceName) => sortableSourceName(sourceName) }
      .flatMap { case (indices, multiband, _) => indices.zip(multiband.bands) }
      .groupBy { case (bandIndex, _) => bandIndex }
      .map { case (bandIndex, bandTiles) => bandIndex -> bandTiles.map { case (_, tile) => tile }.reduce(_ merge _) }

  // Accumulators carried in shuffled records are not registered with the reading task; use its closure instead.
  private[layers] def withTracker(source: RasterSource, tracker: BatchJobMetadataTracker): RasterSource = source match {
    case composite: BandCompositeRasterSource => composite.withMetadataTracker(tracker)
    case other => other
  }

  private[layers] def withTracker(region: RasterRegion, tracker: BatchJobMetadataTracker): RasterRegion = region match {
    case grid: GridBoundsRasterRegion if grid.source.isInstanceOf[BandCompositeRasterSource] =>
      GridBoundsRasterRegion(withTracker(grid.source, tracker), grid.bounds)
    case other => other
  }
}


case class RasterTileLoader() {
  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[RasterTileLoader])
  private val PIXEL_COUNTER = "InputPixels"
  val SOFT_ERROR_MEGAPIXEL_COUNTER = "SoftErrorMegaPixels"


  def readMultibandTileLayer(rasterSources: RDD[LayoutTileSource[SpaceTimeKey]], metadata: TileLayerMetadata[SpaceTimeKey], polygons: Array[MultiPolygon], polygons_crs: CRS, sc: SparkContext, cloudFilterStrategy: CloudFilterStrategy = NoCloudFilterStrategy, useSparsePartitioner: Boolean = true, datacubeParams: Option[DataCubeParameters] = None): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = {
    val polygonsRDD = sc.parallelize(polygons.toIndexedSeq).map {
      _.reproject(polygons_crs, metadata.crs)
    }
    // The requested polygons dictate which SpatialKeys will be read from the source files/streams.
    val requiredSpatialKeys: RDD[(SpatialKey, Iterable[Geometry])] = polygonsRDD.clipToGrid(metadata.layout).groupByKey()
    val retainNoDataTiles = datacubeParams.exists(_.retainNoDataTiles)
    tileSourcesToDataCube(rasterSources, metadata, requiredSpatialKeys, sc, retainNoDataTiles, cloudFilterStrategy, useSparsePartitioner, datacubeParams)
  }

  def loadRasterRegionsToTiles(
                                regions: RDD[(SpaceTimeKey, (RasterRegion, SourceName))],
                                metadata: TileLayerMetadata[SpaceTimeKey],
                                maskStrategy: Option[CloudFilterStrategy],
                                partitioner: Option[SpacePartitioner[SpaceTimeKey]],
                                datacubeParams: Option[DataCubeParameters],
                                sources: Seq[(RasterSource, Feature)],
                                openSearchLinkTitlesWithBandId: Seq[(String, Int)],
                                softErrors: Boolean,
                                collectionRef: String
                              ): MultibandTileLayerRDD[SpaceTimeKey] = {
    val theMaskStrategy: CloudFilterStrategy = maskStrategy.getOrElse(NoCloudFilterStrategy)
    val retainNoDataTiles = datacubeParams.exists(_.retainNoDataTiles)
    val size = openSearchLinkTitlesWithBandId.size * metadata.layout.size
    val tracker = BatchJobMetadataTracker.tracker("")
    tracker.registerCounter(PIXEL_COUNTER)
    tracker.registerCounter(SOFT_ERROR_MEGAPIXEL_COUNTER)
    logger.debug(s"Size: $size")
    if (!datacubeParams.exists(_.loadPerProduct) || theMaskStrategy != NoCloudFilterStrategy) {
      logger.debug(s"Load per product: false - $collectionRef")
      rasterRegionsToTiles(regions, metadata, retainNoDataTiles, theMaskStrategy, partitioner, datacubeParams, Some(collectionRef))
    } else {
      logger.debug(s"Load per product: true - $collectionRef")
      rasterRegionsToTilesLoadPerProductStrategy(regions, metadata, retainNoDataTiles, NoCloudFilterStrategy, partitioner, datacubeParams, openSearchLinkTitlesWithBandId.size, sources, softErrors, collectionRef)
    }
  }

  private def tileSourcesToDataCube(rasterSources: RDD[LayoutTileSource[SpaceTimeKey]], metadata: TileLayerMetadata[SpaceTimeKey], requiredSpatialKeys: RDD[(SpatialKey, Iterable[Geometry])], sc: SparkContext, retainNoDataTiles: Boolean, cloudFilterStrategy: CloudFilterStrategy = NoCloudFilterStrategy, useSparsePartitioner: Boolean = true, datacubeParams: Option[DataCubeParameters] = None, inputFeatures: Option[Seq[Feature]] = None): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = {
    val localSpatialKeys = applySpatialMask(datacubeParams, requiredSpatialKeys, metadata)

    var spatialKeyCount = localSpatialKeys.countApproxDistinct()

    // Remove all source files that do not intersect with the 'interior' of the requested extent.
    // Note: A normal intersect would also include sources that exactly border the requested extent.
    val filteredSources: RDD[LayoutTileSource[SpaceTimeKey]] = rasterSources.filter({ tiledLayoutSource =>
      tiledLayoutSource.source.extent.interiorIntersects(tiledLayoutSource.layout.extent)
    })

    val partitioner = createPartitioner(datacubeParams, localSpatialKeys, filteredSources, metadata)

    //use spatialkeycount as heuristic to choose code path

    var requestedRasterRegions: RDD[(SpaceTimeKey, (RasterRegion, SourceName))] =
      if (spatialKeyCount < 1000) {
        val keys = sc.broadcast(requiredSpatialKeys.map(_._1).collect())
        filteredSources
          .flatMap { tiledLayoutSource => {
            val spaceTimeKeys: Array[SpaceTimeKey] = keys.value.map(tiledLayoutSource.tileKeyTransform(_))
            spaceTimeKeys
              .flatMap(key => tiledLayoutSource.rasterRegionForKey(key).map((key, _)))
              .filter({ case (key, rasterRegion) => metadata.extent.interiorIntersects(key.spatialKey.extent(metadata.layout)) })
              .map { case (key, rasterRegion) => (key, (rasterRegion, tiledLayoutSource.source.name)) }
          }
          }
      } else {
        // Convert RasterSources to RasterRegions.
        val rasterRegions: RDD[(SpaceTimeKey, (RasterRegion, SourceName))] =
          filteredSources
            .flatMap { tiledLayoutSource =>
              tiledLayoutSource.keyedRasterRegions()
                //this filter step reduces the 'Shuffle Write' size of this stage, so it already
                .filter({ case (key, rasterRegion) => metadata.extent.interiorIntersects(key.spatialKey.extent(metadata.layout)) })
                .map { case (key, rasterRegion) => (key, (rasterRegion, tiledLayoutSource.source.name)) }
            }

        // Only use the regions that correspond with a requested spatial key.

        rasterRegions
          .map { case entry @ (spaceTimeKey, _) => (spaceTimeKey.spatialKey, entry) }
          //for sparse keys, this takes a silly amount of time and memory. Just broadcasting spatialkeys and filtering on that may be a lot easier...
          //stage boundary, first stage of data loading ends here!
          .join[Null](requiredSpatialKeys.map { case (spatialKey, _) => (spatialKey, null) })
          .map { case (_, (entry, _)) => entry }

      }

    requestedRasterRegions.name = rasterSources.name
    rasterRegionsToTiles(requestedRasterRegions, metadata, retainNoDataTiles, cloudFilterStrategy, partitioner, datacubeParams)
  }

  private def rasterRegionsToTiles(rasterRegionRDD: RDD[(SpaceTimeKey, (RasterRegion, SourceName))],
                                   metadata: TileLayerMetadata[SpaceTimeKey],
                                   retainNoDataTiles: Boolean,
                                   cloudFilterStrategy: CloudFilterStrategy = NoCloudFilterStrategy,
                                   partitionerOption: Option[SpacePartitioner[SpaceTimeKey]] = None,
                                   datacubeParams: Option[DataCubeParameters] = None,
                                   collectionRef: Option[String] = None,
                                  ) = {
    val partitioner = partitionerOption.getOrElse(SpacePartitioner(metadata.bounds))
    logger.info(s"Cube partitioner index: ${partitioner.index}")
    val totalChunksAcc: LongAccumulator = rasterRegionRDD.sparkContext.longAccumulator("ChunkCount_" + rasterRegionRDD.name)
    val driverTracker = BatchJobMetadataTracker.tracker("")
    // also reached via readMultibandTileLayer, which bypasses loadRasterRegionsToTiles
    driverTracker.registerCounter(PIXEL_COUNTER)
    driverTracker.registerCounter(SOFT_ERROR_MEGAPIXEL_COUNTER)
    val tracker = driverTracker.executorView()
    val loadingTimeAcc = rasterRegionRDD.sparkContext.doubleAccumulator("SecondsPerChunk_" + rasterRegionRDD.name)
    val crs = metadata.crs
    val layout = metadata.layout
    var tiledRDD: RDD[(SpaceTimeKey, MultibandTile)] =
      rasterRegionRDD
        .groupByKey(partitioner)
        .mapPartitions(partitionIterator => {
          val metricAttributes = collectionRef
            .map(ref => Attributes.builder().put("collection_ref", ref).build())
            .getOrElse(Attributes.empty())
          val loadedRDD = {
            val startTime = System.nanoTime()

            val (loadedPartitions, partitionPixels) = loadPartition(partitionIterator, cloudFilterStrategy, totalChunksAcc, tracker, crs, layout)

            val durationNanos = System.nanoTime() - startTime
            RasterTileLoader.recordLoadingMetrics(partitionPixels, durationNanos, metricAttributes, megapixelMeter, megapixelPerSecondMeter)
            if (partitionPixels > 0 && durationNanos > 0) {
              val durationSeconds = durationNanos / 1e9
              val secondsPerChunk = durationSeconds / (partitionPixels / (256.0 * 256))
              loadingTimeAcc.add(secondsPerChunk)
            }
            loadedPartitions
          }
          val withEmptyTiles = if (retainNoDataTiles) {
            loadedRDD.map { case (key, tile) =>
              if (tile.get.bands.forall(_.isNoDataTile)) {
                (key, Some(new EmptyMultibandTile(tile.get.cols, tile.get.rows, tile.get.cellType, tile.get.bandCount)))
              } else {
                (key, tile)
              }
            }
          } else {
            loadedRDD
          }
          withEmptyTiles.filter { case (_, tile) => tile.isDefined && (retainNoDataTiles || !tile.get.bands.forall(_.isNoDataTile)) }
            .map(t => (t._1, t._2.get)).iterator
        }, preservesPartitioning = true)
    tiledRDD = DatacubeSupport.applyDataMask(datacubeParams, tiledRDD, metadata, pixelwiseMasking = true)

    val cRDD = ContextRDD(tiledRDD, metadata)
    cRDD.name = rasterRegionRDD.name
    cRDD
  }


  private def rasterRegionsToTilesLoadPerProductStrategy(rasterRegionRDD: RDD[(SpaceTimeKey, (RasterRegion, SourceName))],
                                                         metadata: TileLayerMetadata[SpaceTimeKey],
                                                         retainNoDataTiles: Boolean,
                                                         cloudFilterStrategy: CloudFilterStrategy = NoCloudFilterStrategy,
                                                         partitionerOption: Option[SpacePartitioner[SpaceTimeKey]] = None,
                                                         datacubeParams: Option[DataCubeParameters] = None,
                                                         expectedBandCount: Int = -1,
                                                         sources: Seq[(RasterSource, Feature)],
                                                         softErrors: Boolean,
                                                         collectionRef: String
                                                        ): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = {

    if (cloudFilterStrategy != NoCloudFilterStrategy) {
      throw new IllegalArgumentException(s"load_collection - $collectionRef: mask_l1c or mask_scl_dilation are not supported by the 'load per product' strategy. Consider using 'to_scl_dilation_mask'.")
    }

    val partitioner = partitionerOption.getOrElse(SpacePartitioner(metadata.bounds))

    logger.info(s"Cube $collectionRef partitioner index: ${partitioner.index}")
    val totalChunksAcc: LongAccumulator = rasterRegionRDD.sparkContext.longAccumulator("ChunkCount_" + rasterRegionRDD.name)
    val tracker = BatchJobMetadataTracker.tracker("").executorView()
    val loadingTimeAcc = rasterRegionRDD.sparkContext.doubleAccumulator("SecondsPerChunk_" + rasterRegionRDD.name)
    val crs = metadata.crs
    val layout = metadata.layout

    /**
     * Determine unique sources, to be used for partitioning.
     * Avoid the use of the rdd to simply compute source names, because this triggers a lot of computation which is then repeated later on, even touching the rasters in some cases.
     */
    val allSources: Array[SourceName] = sources.flatMap(t => {
      t._1 match {
        case compositeRasterSource: BandCompositeRasterSource =>
          //decompose into individual bands, preserving true output band order
          compositeRasterSource.groupedBySource.map(_._1)
        case rasterSource =>
          Seq(rasterSource.name)
      }
    }).distinct.toArray

    rasterRegionRDD.sparkContext.setCallSite(s"load_collection $collectionRef: group by input product")
    val byBandSource: RDD[(SourceName, (Seq[Int], SpaceTimeKey, RasterRegion))] = rasterRegionRDD.flatMap(key_region_sourcename => {
      val key: SpaceTimeKey = key_region_sourcename._1
      val region_sourcename: (RasterRegion, SourceName) = key_region_sourcename._2
      val gridBoundsRasterRegion = region_sourcename._1.asInstanceOf[GridBoundsRasterRegion]
      val source = gridBoundsRasterRegion.source
      val bounds = gridBoundsRasterRegion.bounds
      val result: Seq[(SourceName, (Seq[Int], SpaceTimeKey, RasterRegion))] =
        source match {
          case compositeRasterSource: BandCompositeRasterSource =>
            //decompose into individual physical datasources, one GridBoundsRasterRegion per source, so that
            //reads for the same underlying file/dataset get grouped onto the same partition. The output band
            //index for every band is known upfront from groupedBySource, instead of being re-derived later.
            compositeRasterSource.groupedBySource.map { case (sourceName, outputBandIndices, groupSources) =>
              val subRegion = GridBoundsRasterRegion(
                new BandCompositeRasterSource(groupSources, compositeRasterSource.crs, compositeRasterSource.attributes,
                  compositeRasterSource.predefinedExtent, readFullTile = true, softErrors = softErrors,
                  metadataTracker = compositeRasterSource.metadataTracker),
                bounds)
              (sourceName, (outputBandIndices, key, subRegion))
            }

          case otherSource =>
            Seq((otherSource.name, (Seq(0), key, gridBoundsRasterRegion)))
        }
      result
    })


    val theCellType = metadata.cellType
    rasterRegionRDD.sparkContext.setCallSite(s"load_collection $collectionRef: read by input product")
    val partitionedBySource = byBandSource.groupByKey(new ByKeyPartitioner(allSources))
    val jobId: String = System.getenv("OPENEO_BATCH_JOB_ID")

    val value1 = partitionedBySource.mapPartitions(
      (partition: Iterator[(SourceName, Iterable[(Seq[Int], SpaceTimeKey, RasterRegion)])]) => {
        val metricAttributes = Attributes.builder().put("collection_ref", collectionRef).build()
        val startTime = System.nanoTime()
        val (loadedPartition, partitionPixels) = loadPartitionBySource(partition, cloudFilterStrategy, totalChunksAcc, tracker, crs, layout, theCellType)
        val durationNanos = System.nanoTime() - startTime

        if (partitionPixels > 0) {
          RasterTileLoader.recordLoadingMetrics(partitionPixels, durationNanos, metricAttributes, megapixelMeter, megapixelPerSecondMeter)
          if (durationNanos > 0) {
            val durationSeconds = durationNanos / 1e9
            val secondsPerChunk = durationSeconds / (partitionPixels / (256.0 * 256))
            loadingTimeAcc.add(secondsPerChunk)
          }
        }
        loadedPartition
      },
      preservesPartitioning = true
    )
    val value = value1.groupByKey(partitioner)
    var tiledRDD: RDD[(SpaceTimeKey, MultibandTile)] = value.mapValues((tiles: Iterable[(Seq[Int], MultibandTile, SourceName)]) => {
      var mergedBands: Map[Int, Tile] = RasterTileLoader.mergeByOutputBand(tiles)
      for (x <- 0 until expectedBandCount) {
        if (!mergedBands.contains(x)) {
          val allSources = tiles.map { case (indices, _, _) => indices }.toList.distinct.sortBy(_.headOption)
          logger.warn(s"load_collection/load_stac - $collectionRef: Band " + x + " is missing in the input data. Filling with empty tile. Sources: " + allSources.mkString(", ") + s" stage ${TaskContext.get().stageId()} - attempt ${TaskContext.get().stageAttemptNumber()}")
          val (_, someTile) = mergedBands.head
          mergedBands = mergedBands + (x -> someTile.prototype(someTile.cols, someTile.rows))
        }
      }
      val mergedTile = MultibandTile(mergedBands.toSeq.sortBy { case (bandIndex, _) => bandIndex }.map { case (_, tile) => tile })
      mergedTile
    })
    val withEmptyTiles = tiledRDD.mapValues {
      case tile if retainNoDataTiles && tile.bands.forall(_.isNoDataTile) =>
        new EmptyMultibandTile(tile.cols, tile.rows, tile.cellType, tile.bandCount)
      case tile =>
        tile
    }
    tiledRDD = withEmptyTiles.filter { case (_, tile) => retainNoDataTiles || !tile.bands.forall(_.isNoDataTile) }

    rasterRegionRDD.sparkContext.setCallSite(s"load_collection - $collectionRef: apply mask pixel wise")
    tiledRDD = DatacubeSupport.applyDataMask(datacubeParams, tiledRDD, metadata, pixelwiseMasking = true)
    rasterRegionRDD.sparkContext.clearCallSite()
    val cRDD = ContextRDD(tiledRDD, metadata)
    cRDD.name = rasterRegionRDD.name
    cRDD
  }


  private def loadPartition(partitionIterator: Iterator[(SpaceTimeKey, Iterable[(RasterRegion, SourceName)])], cloudFilterStrategy: CloudFilterStrategy, totalChunksAcc: LongAccumulator, tracker: BatchJobMetadataTracker, crs: CRS, layout: LayoutDefinition) = {
    val totalPixelsPartition = new AtomicLong()
    val loadedPartitions = partitionIterator.toParArray.map { case (spaceTimeKey, allRegions) =>
      val tileForRegion = allRegions
        .toSeq
        .flatMap { case (unboundRegion, sourceName: SourceName) =>
          val rasterRegion = RasterTileLoader.withTracker(unboundRegion, tracker)
          val result: Option[(MultibandTile, SourceName)] = cloudFilterStrategy match {

            case _ =>
              cloudFilterStrategy.loadMasked(new MaskTileLoader {
                override def loadMask(bufferInPixels: Int, sclBandIndex: Int): Option[Raster[MultibandTile]] = {
                  val gridBoundsRasterRegion = rasterRegion.asInstanceOf[GridBoundsRasterRegion]
                  val bufferedGridBounds = gridBoundsRasterRegion.bounds.buffer(bufferInPixels, bufferInPixels, clamp = false)

                  val maskOption = gridBoundsRasterRegion.source.read(bufferedGridBounds, Seq(sclBandIndex))

                  maskOption.map { mask =>
                    val expectedTileSize = gridBoundsRasterRegion.cols + 2 * bufferInPixels

                    if (mask.cols == expectedTileSize && mask.rows == expectedTileSize) mask // an optimization really
                    else { // raster can be smaller than requested extent
                      val emptyBufferedRaster: Raster[MultibandTile] = {
                        val bufferedExtent = gridBoundsRasterRegion.source.gridExtent.extentFor(bufferedGridBounds, clamp = false)

                        // warning: convoluted way of creating a NODATA tile
                        val arbitraryNoDataCellType = FloatConstantNoDataCellType
                        val emptyBufferedTile =
                          FloatConstantTile(arbitraryNoDataCellType.noDataValue, cols = expectedTileSize, rows = expectedTileSize, arbitraryNoDataCellType)
                            .toArrayTile() // TODO: not materializing messes up the NODATA value
                            .convert(mask.cellType)

                        Raster(MultibandTile(emptyBufferedTile), bufferedExtent)
                      }

                      emptyBufferedRaster merge mask
                    }
                  }
                }

                override def loadData: Option[MultibandTile] = {
                  for {
                    Raster(tile, _) <- rasterRegion.raster
                  } yield {
                    tile.cellType match {
                      case originalCellType: NoNoData =>
                        val noDataCellType = GeneralUtils.widenedCellTypeWithNoData(originalCellType)
                        logger.debug(s"converting tile cell type from $originalCellType to $noDataCellType with NODATA")
                        tile convert noDataCellType
                      case _ => tile
                    }
                  }
                }
              }).map((_, sourceName))
          }
          if (result.isDefined) {
            val mbTile = result.get._1
            val totalPixels = mbTile.rows.toLong * mbTile.cols * mbTile.bandCount
            totalPixelsPartition.addAndGet(totalPixels)
            totalChunksAcc.add(totalPixels / (256 * 256))
            tracker.add(PIXEL_COUNTER, totalPixels)
          }
          result
        }
        .sortWith { case ((leftMultibandTile, leftSourcePath), (rightMultibandTile, rightSourcePath)) =>
          if (leftMultibandTile.band(0).isInstanceOf[PaddedTile] && !rightMultibandTile.band(0).isInstanceOf[PaddedTile]) true
          else if (!leftMultibandTile.band(0).isInstanceOf[PaddedTile] && rightMultibandTile.band(0).isInstanceOf[PaddedTile]) false
          else {
            sortableSourceName(leftSourcePath) < sortableSourceName(rightSourcePath)
          }
        }
        .map { case (multibandTile, _) => multibandTile }
        .reduceOption(_ merge _)

      (spaceTimeKey, tileForRegion)
    }

    (loadedPartitions, totalPixelsPartition.get())
  }


  private def loadPartitionBySource(partition: Iterator[(SourceName, Iterable[(Seq[Int], SpaceTimeKey, RasterRegion)])], cloudFilterStrategy: CloudFilterStrategy, totalChunksAcc: LongAccumulator, tracker: BatchJobMetadataTracker, crs: CRS, layout: LayoutDefinition, cellType: CellType) = {
    var totalPixelsPartition = 0L
    val tiles: Iterator[(SpaceTimeKey, (Seq[Int], MultibandTile, SourceName))] = partition.flatMap { case (sourceName, entries) =>
      val keys = entries.map { case (_, key, _) => key }.asJavaCollection
      val (firstIndices, _, firstRegion) = entries.head
      val source = RasterTileLoader.withTracker(firstRegion.asInstanceOf[GridBoundsRasterRegion].source, tracker)
      val bounds = entries.map { case (_, _, region) => region.asInstanceOf[GridBoundsRasterRegion].bounds }.toSeq
      val intersections: Seq[Option[GridBounds[Long]]] = bounds.map(_.intersection(source.dimensions)).toSeq
      // The true, absolute output-band indices for this source group, as computed by BandCompositeRasterSource.groupedBySource.
      // Assumed consistent across all features sharing this SourceName within the collection.
      val theIndices: Seq[Int] = firstIndices

      val allRasters =
        try {
          source.readBounds(bounds).map(_.mapTile {
            _ convert cellType
          }).toSeq
        } catch {
          case e: Exception => throw new IOException(s"load_collection/load_stac: error while reading from: ${source.name.toString}. Detailed error: ${e.getMessage}", e)
        }

      val totalPixels = allRasters.map(tile => tile.cols.toLong * tile.rows * tile.tile.bandCount).sum
      val keySeq = keys.iterator().asScala.toSeq
      val paddedRasters = allRasters.zipWithIndex.flatMap { case (raster, index) => {
        val intersection = intersections(index)
        val theBounds = bounds(index)
        val theKey = keySeq(index)
        //apply padding, as done in GridBoundsRasterRegion
        if (intersection.isEmpty) {
          None
        }
        else if (raster.tile.cols == theBounds.width && raster.tile.rows == theBounds.height)
          Some((theKey, raster))
        else {
          val colOffset = RasterTileLoader.paddingOffset(theBounds.colMin, intersection.get.colMin, theBounds.width, raster.tile.cols)
          val rowOffset = RasterTileLoader.paddingOffset(theBounds.rowMin, intersection.get.rowMin, theBounds.height, raster.tile.rows)
          if (raster.tile.cols + colOffset > theBounds.width || raster.tile.rows + rowOffset > theBounds.height)
            throw new IllegalStateException(s"load_collection/load_stac: raster of ${raster.tile.cols}x${raster.tile.rows} read from ${source.name.toString} " +
              s"for window $theBounds (source dimensions ${source.dimensions}, intersection ${intersection.get}) does not fit at offset ($colOffset, $rowOffset)")
          Some((theKey, raster.mapTile {
            //GridBounds(16,0,79,58)
            //coloffset = 16 , rowOffset = 0
            // band = 64 x 59
            //theBounds = 64x64
            //require((chunk.cols (64) + colOffset (16)  <= cols (64)) && (chunk.rows + rowOffset <= rows),
            // chunk at GridBounds(16,0,79,58) exceeds tile boundary at (64, 64)
            _.mapBands { (_, band) => PaddedTile(band, colOffset, rowOffset, theBounds.width.toInt, theBounds.height.toInt) }
          }))
        }
      }
      }

      totalPixelsPartition += totalPixels
      totalChunksAcc.add(totalPixels / (256 * 256))
      tracker.add(PIXEL_COUNTER, totalPixels)
      // Keep keys aligned with their rasters (rasters with empty intersection are dropped above)
      paddedRasters.map { case (key, b) => (key, (theIndices, b.tile, sourceName)) }.iterator

    }
    (tiles.toVector.iterator, totalPixelsPartition) // materialize to actually read partition elements and take time
  }

}
