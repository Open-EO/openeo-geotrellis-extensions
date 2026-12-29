package org.openeo.geotrellis

import geotrellis.layer.SpatialKey._
import geotrellis.layer.TileLayerMetadata.toLayoutDefinition
import geotrellis.layer.{Metadata, SpaceTimeKey, TileLayerMetadata, _}
import geotrellis.proj4.CRS
import io.circe.Json
import io.circe.syntax.EncoderOps
import geotrellis.raster._
import geotrellis.raster.buffer.{BufferSizes, BufferedTile}
import geotrellis.raster.crop.Crop
import geotrellis.raster.crop.Crop.Options
import geotrellis.raster.io.geotiff.compression.DeflateCompression
import geotrellis.raster.io.geotiff.{GeoTiffOptions, Tags}
import geotrellis.raster.mapalgebra.focal.{Convolve, Kernel, TargetCell}
import geotrellis.raster.rasterize.Rasterizer
import geotrellis.raster.resample.{NearestNeighbor, ResampleMethod}
import geotrellis.spark.partition.{PartitionerIndex, SpacePartitioner}
import geotrellis.spark.{MultibandTileLayerRDD, _}
import geotrellis.util._
import geotrellis.vector.Extent.toPolygon
import geotrellis.vector._
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd._
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.{HashPartitioner, Partitioner, SparkContext, SparkEnv, TaskContext}
import org.locationtech.jts.geom.TopologyException
import org.locationtech.jts.geom.util.GeometryFixer
import org.locationtech.jts.operation.union.UnaryUnionOp
import org.openeo.geotrellis.GeneralUtils.{cellTypeUnionWithNoData, safeConvert}
import org.openeo.geotrellis.OpenEOProcessScriptBuilder.OpenEOProcess
import org.openeo.geotrellis.focal.Implicits.withFocalTileRDDMethods
import org.openeo.geotrellis.focal._
import org.openeo.geotrellis.netcdf.NetCDFRDDWriter.ContextSeq
import org.openeo.geotrelliscommon.DatacubeSupport.maybePartitionerIndex
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, ByTileSpatialPartitioner, ConfigurableSpaceTimePartitioner, ConfigurableSpatialPartitionerReduceZ, DatacubeSupport, FFTConvolve, LegacySCLConvolutionFilter, OpenEORasterCube, OpenEORasterCubeMetadata, SCLConvolutionFilter, SCLMaskFilter, SpaceTimeByMonthPartitioner, SparseSpaceOnlyPartitioner, SparseSpaceTimePartitioner, SparseSpatialPartitioner, SpatialKeysProvider}
import org.slf4j.LoggerFactory

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZonedDateTime}
import java.util
import scala.collection.parallel.CollectionConverters._
import scala.collection.{immutable, mutable}
import scala.jdk.CollectionConverters._
import scala.reflect._


object OpenEOProcesses{

  private val logger = LoggerFactory.getLogger(classOf[OpenEOProcesses])
  private val DEFAULT_MAX_PARTITION_SIZE_IN_MB = 500.0
  private val DEFAULT_BAND_COUNT = 6
  private val DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT = DatacubeSupport.DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT
  /** Exit code used by [[OpenEOProcesses#failOnce]] to kill an executor. */
  val FailOnceExitCode = 42

  /** Thrown by [[OpenEOProcesses#failOnce]] when the task runs in the driver JVM (local mode). */
  class FailOnceException(message: String) extends RuntimeException(message)

  /**
    * Convolve a single tile with the given kernel, choosing between a direct spatial
    * convolution and an FFT-based convolution depending on kernel size.
    * This is the reusable "kernel operation" also used by [[OpenEOProcesses#apply_kernel]],
    * factored out so it can be reused by other single-tile operations such as majority-vote
    * postprocessing (see [[org.openeo.geotrellis.MajorityVote]]).
    */
  private[geotrellis] def convolveTile(tile: Tile, kernelTile: Tile, bounds: Option[GridBounds[Int]] = None): Tile = {
    if (kernelTile.cols > 10 || kernelTile.rows > 10) {
      val convolved = FFTConvolve(tile, kernelTile)
      bounds.map(convolved.crop).getOrElse(convolved)
    } else {
      val k = new Kernel(kernelTile)
      Convolve(tile, k, bounds, TargetCell.All)
    }
  }

  private def timeseriesForBand(b: Int, values: Iterable[(SpaceTimeKey, MultibandTile)],cellType: CellType) = {
    MultibandTile(values.toList.sortBy(_._1.instant).map(_._2.band(b)).map( t => {
      if(t.cellType != cellType){
        safeConvert(t, cellType)
      }else{
        t
      }
    }))

  }

  private implicit def sc: SparkContext = SparkContext.getOrCreate()

  private def firstTile(tiles: Iterable[MultibandTile]) = {
    tiles.filterNot(_.isInstanceOf[EmptyMultibandTile]).headOption.getOrElse(tiles.head)
  }
  private def createTemporalCallback(function: OpenEOProcess,context:Map[String,Any], expectedCellType: CellType) = {
    val applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[SpaceTimeKey, MultibandTile] = values => {

      val aTile = firstTile(values.map(_._2))
      val labels = values.map(_._1).toList.sortBy(_.instant)
      val theContext = context + ("array_labels"->labels.map(_.time.format(DateTimeFormatter.ISO_INSTANT)))

      val functionWithContext = function.apply(theContext)
      var range = 0 until aTile.bandCount

      val callback: Int => Iterable[(SpaceTimeKey, (Int, Tile))] = b => {
        val temporalTile = timeseriesForBand(b, values, expectedCellType)
        val resultTiles = functionWithContext(temporalTile.bands)
        var resultLabels: Iterable[(SpaceTimeKey, Tile)] = labels.zip(resultTiles)
        resultLabels.map(t => (t._1, (b, t._2)))
      }

      val resultMap =
      if (aTile.bandCount>1 ) {
        range.par.flatMap(callback).seq
      }else{
        range.flatMap(callback)
      }

      resultMap.groupBy { case (label, _) => label }.map { case (label, entries) =>
        val sortedBands = entries.map { case (_, bandWithTile) => bandWithTile }.toList
          .sortBy { case (bandIndex, _) => bandIndex }
          .map { case (_, tile) => tile }
        (label, MultibandTile(sortedBands))
      }

    }
    applyToTimeseries
  }

  /**
   * Determines the appropriate partitioner index for the maximum partition size based on the input parameters.
   *
   * @param nrBands              The number of bands in the tile.
   * @param tileSize             The size of the tile in number of pixels (cols*rows).
   * @param cellTypeBits         The number of bits used for the cell type (e.g., 8 for Byte, 16 for Short, etc.).
   * @param maxPartitionSizeInMb The maximum size of each partition in megabytes. Default is 500.0 MB.
   * @return A partitioner index of type `PartitionerIndex[K]` tailored to ensure the partitions adhere to the specified maximum size.
   */
  def getPartitionerIndexForMaxPartitionSize[K](nrBands: Int, tileSize: Int, cellTypeBits: Int, maxPartitionSizeInMb: Double = DEFAULT_MAX_PARTITION_SIZE_IN_MB)(implicit t:ClassTag[K]): PartitionerIndex[K] = {
    // Estimate the maximum amount of records required to hit maxPartitionSizeInMb,
    // then calculate the max indexReduction that remains under this amount of records.
    val tileSizeInMb: Double = (nrBands * tileSize * cellTypeBits).toDouble / (8 * 1024 * 1024)
    val maxRecordsPerPartition: Double = math.min(maxPartitionSizeInMb / tileSizeInMb, 1024)
    val indexReduction = math.max(math.ceil(math.log(maxRecordsPerPartition) / math.log(2)).toInt - 1, 1)
    t match {
      case spaceTag if spaceTag == ClassTag(classOf[SpatialKey]) => {
        logger.info(s"Creating ConfigurableSpatialPartitionerReduceZ($indexReduction) based on tile size: $tileSize, band count: $nrBands, cell type bits: $cellTypeBits, tileSizeInMb: $tileSizeInMb")
        new ConfigurableSpatialPartitionerReduceZ(indexReduction).asInstanceOf[PartitionerIndex[K]]
      }
      case _ => {
        logger.info(s"Creating ConfigurableSpaceTimePartitioner($indexReduction) based on tile size: $tileSize, band count: $nrBands, cell type bits: $cellTypeBits, tileSizeInMb: $tileSizeInMb")
        new ConfigurableSpaceTimePartitioner(indexReduction).asInstanceOf[PartitionerIndex[K]]
      }
    }
  }


  /**
   * The partitioner of a cube that is grouped per spatial key (all times of a spatial key in the same partition), for the
   * cube that results from reducing the time dimension: records stay in their partition, but their key is now a SpatialKey.
   * Only a sparse index that knows its (spatial) keys is converted; for other indices there is None, and the result then
   * has no partitioner rather than a wrongly typed one.
   */
  private[geotrellis] def spaceTimeToSpatialPartitioner(partitioner: SpacePartitioner[SpaceTimeKey],
                                                        spatialBounds: Bounds[SpatialKey]): Option[SpacePartitioner[SpatialKey]] = {
    if (spatialBounds.isEmpty) return None
    val index: Option[PartitionerIndex[SpatialKey]] = partitioner.index match {
      case sparse: SparseSpaceOnlyPartitioner =>
        sparse.theKeys.map(keys => new SparseSpatialPartitioner(sparse.indices, sparse.indexReduction, Some(keys.map(_.spatialKey).distinct)))
      case byTile: ByTileSpacetimePartitioner =>
        byTile.theKeys.map { keys =>
          // a SpacePartitioner numbers its partitions by the position of their region, so keep the order of theKeys
          val indices =
            if (byTile.indexReduction == 0) keys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = 0))
            else keys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = byTile.indexReduction)).distinct
          new SparseSpatialPartitioner(indices, byTile.indexReduction, Some(keys.distinct))
        }
      case _ => None
    }
    index
      .map(i => SpacePartitioner(spatialBounds)(implicitly, implicitly, i))
      .filter(_.numPartitions == partitioner.numPartitions)
  }

  def findPartitionerSpatialKeys[K: SpatialComponent: ClassTag](datacube: MultibandTileLayerRDD[K]): Option[Array[SpatialKey]] = {
    datacube.partitioner match {
      case Some(sp: SpacePartitioner[_]) =>
        sp.index match {
          case value: SpatialKeysProvider => value.spatialKeys
          case _ => Option.empty
        }
      case _ => Option.empty
    }
  }

  def findPartitionerKeys(datacube: MultibandTileLayerRDD[SpaceTimeKey]): Option[Array[SpaceTimeKey]] = {
    datacube.partitioner match {
      case Some(sp: SpacePartitioner[_]) =>
        sp.index match {
          case p: SparseSpaceTimePartitioner => p.theKeys
          case p: SparseSpaceOnlyPartitioner => p.theKeys
          case _ => Option.empty
        }
      case _ => Option.empty
    }
  }

  /**
   * Merges vectorized features: all polygons with the same value are unioned (merging polygons that were split
   * over tile borders), invalid results are repaired with JTS GeometryFixer, and the result is split
   * into one feature per polygon again.
   * Output is sorted by position (top-to-bottom, then left-to-right), with value as tie-breaker, to obtain stable feature ids.
   */
  private[geotrellis] def mergeVectorizedFeatures(features: Seq[PolygonFeature[Int]]): Seq[PolygonFeature[Int]] = {
    val merged: IndexedSeq[PolygonFeature[Int]] = features.groupBy(_.data).toIndexedSeq.flatMap { case (value, feats) =>
      val geoms: Seq[Geometry] = feats.map(_.geom)
      val unioned: Geometry =
        try {
          UnaryUnionOp.union(geoms.asJava)
        } catch {
          case e: TopologyException =>
            logger.debug(s"Union of vectorized polygons failed, retrying with fixed geometries: ${e.getMessage}")
            UnaryUnionOp.union(geoms.map(GeometryFixer.fix).asJava)
        }
      if (unioned == null || unioned.isEmpty) {
        Seq.empty
      } else {
        val valid = if (unioned.isValid) unioned else GeometryFixer.fix(unioned)
        val polygons = (0 until valid.getNumGeometries)
          .map(valid.getGeometryN)
          .collect { case p: Polygon if !p.isEmpty => p }
        polygons.map(p => Feature(p, value))
      }
    }
    merged.sortBy(f => {
      val env = f.geom.getEnvelopeInternal
      (-env.getMaxY, env.getMinX, f.data)
    })
  }
}

class OpenEOProcesses extends Serializable {

  import OpenEOProcesses._

  def wrapCube[K](datacube:MultibandTileLayerRDD[K]): OpenEORasterCube[K] = {
    return new OpenEORasterCube[K](datacube,datacube.metadata,new OpenEORasterCubeMetadata(Seq.empty))
  }


  def reduceTimeDimension(datacube: MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder: OpenEOProcessScriptBuilder, context: java.util.Map[String, Any]): MultibandTileLayerRDD[SpatialKey] = {
    datacube.context.setCallSite(s"reduce_dimension target='t' ${maybePartitionerIndex(datacube)}")
    try {
      val rdd = transformTimeDimension[SpatialKey](datacube, scriptBuilder, context, reduce = true)
      val spatialBounds = datacube.metadata.bounds.flatMap(b => KeyBounds(b.minKey.spatialKey, b.maxKey.spatialKey))
      ContextRDD(
        rdd,
        new TileLayerMetadata[SpatialKey](
          cellType = scriptBuilder.getOutputCellType(),
          layout = datacube.metadata.layout,
          extent = datacube.metadata.extent,
          crs = datacube.metadata.crs,
          bounds = spatialBounds
        )
      )
    } finally {
      datacube.context.clearCallSite()
    }
  }

  /**
   * apply_dimension, over time dimension
   * @param datacube
   * @param scriptBuilder
   * @param context
   * @return
   */
  def applyTimeDimension(datacube:MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder:OpenEOProcessScriptBuilder,context: java.util.Map[String,Any]):MultibandTileLayerRDD[SpaceTimeKey] = {
    datacube.context.setCallSite(s"apply_dimension target='t' ${maybePartitionerIndex(datacube)}")
    try{
      val rdd = transformTimeDimension[SpaceTimeKey](datacube, scriptBuilder, context)
      val partitionedRdd = datacube.partitioner.map(rdd.partitionBy).getOrElse(rdd)
      ContextRDD(partitionedRdd, datacube.metadata.copy(cellType = scriptBuilder.getOutputCellType()))
    }finally{
      datacube.context.clearCallSite()
    }

  }

    private def transformTimeDimension[KT](datacube: MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder: OpenEOProcessScriptBuilder, context: util.Map[String, Any], reduce:Boolean=false): RDD[(KT, MultibandTile)] = {
      val expectedCellType = datacube.metadata.cellType
      val applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[KT, MultibandTile] =
        if(reduce){
          val callback = createTemporalCallback(scriptBuilder.inputFunction.asInstanceOf[OpenEOProcess], context.asScala.toMap, expectedCellType)
          val applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[SpatialKey, MultibandTile] = values => {
            callback(values).map(t=>(t._1.spatialKey,t._2))
          }
          applyToTimeseries.asInstanceOf[Iterable[(SpaceTimeKey, MultibandTile)] => Map[KT,MultibandTile]]
        }else{
          createTemporalCallback(scriptBuilder.inputFunction.asInstanceOf[OpenEOProcess], context.asScala.toMap, expectedCellType).asInstanceOf[Iterable[(SpaceTimeKey, MultibandTile)] => Map[KT,MultibandTile]]
        }

      transformTimeDimension(datacube,applyToTimeseries,reduce)
    }

  private[geotrellis] def transformTimeDimension[KT](datacube: MultibandTileLayerRDD[SpaceTimeKey],applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[KT, MultibandTile],  reduce:Boolean ): RDD[(KT, MultibandTile)] = {
    val index: Option[PartitionerIndex[SpaceTimeKey]] = maybePartitionerIndex(datacube)
    val metadataBounds = datacube.metadata.bounds
    val singleTemporalSlice = metadataBounds.exists(bounds => bounds.maxKey.time == bounds.minKey.time)
    logger.info(s"Applying callback on time dimension of cube with partitioner: ${datacube.partitioner.getOrElse("no partitioner")} - index: ${index.getOrElse("no index")} and metadata ${datacube.metadata}")
    val rdd: RDD[(SpaceTimeKey, MultibandTile)] = index match {
      case Some(_: SparseSpaceOnlyPartitioner | _: ByTileSpacetimePartitioner) =>
        datacube
      case Some(_) if singleTemporalSlice =>
        datacube
      case _ =>
        val keys: Option[Array[SpatialKey]] = findPartitionerSpatialKeys(datacube)
        val spatiallyGroupingIndex = keys match {
          case Some(spatialKeys) =>
            val bandCount = maybeBandCount(datacube).getOrElse {
              logger.warn(f"Could not determine band count for partitioning purposes.  Using $DEFAULT_BAND_COUNT as a default.")
              DEFAULT_BAND_COUNT
            }
            val reduction =
              if (singleTemporalSlice) {
                DatacubeSupport.computeReductionForTileSize(datacube.metadata.tileCols, datacube.metadata.tileRows, bandCount, datacube.metadata.cellType.bits, DEFAULT_MAX_PARTITION_SIZE_IN_MB.intValue)
              } else {
                val distinctTemporalKeyCount: Int = findPartitionerKeys(datacube) match {
                  case Some(partitionerKeys) =>
                    partitionerKeys.groupBy(_.spatialKey).map { case (_, ks) => ks.length }.max
                  case None =>
                    logger.warn(f"Could not determine max number of distinct instants per key for partitioning purposes.  Using $DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT as a default.")
                    DEFAULT_DISTINCT_TEMPORAL_KEY_COUNT
                }
                logger.debug(f"Max number of distinct instants per key: ${distinctTemporalKeyCount}.")
                val tileSizeInMb: Double = (bandCount * datacube.metadata.tileLayout.tileSize * datacube.metadata.cellType.bytes).toDouble / (1024 * 1024)
                val maxRecordsPerPartition: Double = math.min(DEFAULT_MAX_PARTITION_SIZE_IN_MB / (tileSizeInMb * distinctTemporalKeyCount), 1024)
                math.max(math.ceil(math.log(maxRecordsPerPartition) / math.log(2)).toInt - 1, 1)
              }
            new SparseSpaceOnlyPartitioner(spatialKeys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = 0)).distinct.sorted, indexReduction = reduction, findPartitionerKeys(datacube))
          case None =>
            new ByTileSpacetimePartitioner(indexReduction = computeByTileIndexReduction(datacube))
        }
        logger.info(f"Regrouping data cube along the time dimension, with index $spatiallyGroupingIndex. Cube metadata: ${datacube.metadata}")
        val partitioner: Partitioner = new SpacePartitioner[SpaceTimeKey](datacube.metadata.bounds)(implicitly, implicitly, spatiallyGroupingIndex)
        //regular partitionBy doesn't work because Partitioners appear to be equal while they're not
        new ShuffledRDD[SpaceTimeKey,MultibandTile,MultibandTile](datacube, partitioner)
      }
    // The keys of the output are only the same as the input keys if there is no reduction.
    val transformed = rdd.mapPartitions(p => {
      val bySpatialKey: Map[SpatialKey, Seq[(SpaceTimeKey, MultibandTile)]] = p.toSeq.groupBy(_._1.spatialKey)
      bySpatialKey.view.mapValues(applyToTimeseries).flatMap(_._2).iterator
    }, preservesPartitioning = false)

    if (reduce) {
      // all times of a spatial key are in the same partition, so the result is partitioned by spatial key
      val spatialBounds: Bounds[SpatialKey] = metadataBounds.flatMap(b => KeyBounds(b.minKey.spatialKey, b.maxKey.spatialKey))
      val spatialPartitioner = rdd.partitioner.collect { case p: SpacePartitioner[SpaceTimeKey @unchecked] => p }
        .flatMap(spaceTimeToSpatialPartitioner(_, spatialBounds))
      spatialPartitioner match {
        case Some(partitioner) =>
          new PartitionerOverrideRDD(transformed.asInstanceOf[RDD[(SpatialKey, MultibandTile)]], partitioner).asInstanceOf[RDD[(KT, MultibandTile)]]
        case None => transformed
      }
    } else {
      transformed
    }
  }



  private[geotrellis] def computeByTileIndexReduction(datacube: MultibandTileLayerRDD[SpaceTimeKey]): Int = {
    val bandCount = maybeBandCount(datacube).getOrElse(DEFAULT_BAND_COUNT)
    DatacubeSupport.computeByTileIndexReduction(datacube.metadata, bandCount)
  }

  /**
   * apply_dimension, over time dimension
   *
   * @param datacube
   * @param scriptBuilder
   * @param context
   * @return
   */
  def applyTimeDimensionTargetBands(datacube:MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder:OpenEOProcessScriptBuilder,context: java.util.Map[String,Any]):MultibandTileLayerRDD[SpatialKey] = {
    val expectedCelltype = datacube.metadata.cellType

    val function = scriptBuilder.inputFunction.asInstanceOf[OpenEOProcess]
    val currentTileSize = datacube.metadata.tileLayout.tileSize
    var tileSize = context.getOrDefault("TileSize",0).asInstanceOf[Int]
    if(currentTileSize>=512*512 && tileSize==0) {
      tileSize = 128//right value here depends on how many bands we're going to create, but can be a high number
    }

    val index = maybePartitionerIndex(datacube)
    SparkContext.getOrCreate().setCallSite(s"apply_dimension target='bands' TileSize: $tileSize Input index: $index ")

    val retiled =
      if (tileSize > 0 && tileSize <= 1024) {
        val theResult = retileGeneric(datacube, tileSize, tileSize, 0, 0)
        theResult
      } else {
        datacube
      }

    val outputCelltype = scriptBuilder.getOutputCellType()
    val applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[SpatialKey, MultibandTile] = tiles => {
      val aTile = firstTile(tiles.map(_._2))
      val theKey = tiles.head._1.spatialKey

      val labels = tiles.map(_._1).toList.sortBy(_.instant)
      val theContext = context.asScala.toMap + ("array_labels" -> labels.map(_.time.format(DateTimeFormatter.ISO_INSTANT)))
      val tileFunction: Seq[Tile] => Seq[Tile] = function(theContext)

      val range = 0 until aTile.bandCount
      val callback: Int => (Int, Seq[Tile]) = b => {
        val temporalTile = timeseriesForBand(b, tiles, expectedCelltype)
        (b, tileFunction(temporalTile.bands))
      }
      val result = if(aTile.bandCount>1 ) {
        range.par.map(callback).seq.sortBy(_._1)
      }else {
        range.map(callback)
      }

      val resultTile = result.flatMap(_._2)
      if(resultTile.nonEmpty) {
        Map( theKey -> MultibandTile(resultTile) )
      }else{
        // Note: Is this code ever reached? aTile.bandCount is always > 0.
        Map( theKey -> new EmptyMultibandTile(aTile.cols,aTile.rows,outputCelltype) )
      }

    }

    val resultRDD = transformTimeDimension(retiled,applyToTimeseries,reduce = false)

    val newBounds = retiled.metadata.bounds.asInstanceOf[KeyBounds[SpaceTimeKey]].toSpatial

    val keys = findPartitionerSpatialKeys(datacube)
    val spatiallyGroupingIndex = keys match {
      case Some(spatialKeys) =>
        new SparseSpatialPartitioner(spatialKeys.map(ByTileSpatialPartitioner.toIndex).distinct.sorted, 0, Some(spatialKeys))
      case None =>
        ByTileSpatialPartitioner
    }
    val partitioner: Partitioner = new SpacePartitioner[SpatialKey](newBounds)(implicitly, implicitly, spatiallyGroupingIndex)

    SparkContext.getOrCreate().clearCallSite()
    ContextRDD(resultRDD.partitionBy(partitioner),retiled.metadata.copy(bounds = newBounds,cellType = outputCelltype))
  }

  private def groupOnTimeDimension(datacube: MultibandTileLayerRDD[SpaceTimeKey]) = {
    val targetBounds = datacube.metadata.bounds.asInstanceOf[KeyBounds[SpaceTimeKey]].toSpatial

    val keys: Option[Array[SpatialKey]] = findPartitionerSpatialKeys(datacube)

    val index = keys match {
      case Some(spatialKeys) =>
        new SparseSpatialPartitioner(spatialKeys.map(SparseSpaceOnlyPartitioner.toIndex(_, indexReduction = 0)).distinct.sorted, 0, Some(spatialKeys))
      case None =>
        ByTileSpatialPartitioner
    }

    logger.info(f"Regrouping data cube along the time dimension, with index $index. Cube metadata: ${datacube.metadata}")
    val partitioner: Partitioner = new SpacePartitioner[SpatialKey](targetBounds)(implicitly, implicitly, index)

    val groupedOnTime = datacube.groupBy[SpatialKey]((t: (SpaceTimeKey, MultibandTile)) => t._1.spatialKey, partitioner)
    groupedOnTime
  }


  /**
   * @param datacube The datacube to be masked. The celltype is assumed to be Float with NoDataHandling.
   * @param projectedPolygons A list of polygons to mask the original datacube with.
   * @param maskValue The value used for any cell outside of the polygon.
   *                  This allows for a distinction between NoData cells within the polygon,
   *                  and areas outside of it.
   * @return A new RDD with a list of masked tiles for every polygon in projectedPolygons.
   */
  def groupAndMaskByGeometry(datacube: MultibandTileLayerRDD[SpaceTimeKey],
                             projectedPolygons: ProjectedPolygons,
                             maskValue: java.lang.Double
                            ): RDD[(MultiPolygon, Iterable[(Extent, Long, MultibandTile)])] = {
    val useNoDataMask = maskValue == null
    val polygonsBC: Broadcast[List[MultiPolygon]] = SparkContext.getOrCreate().broadcast(projectedPolygons.polygons.toList)
    val layout = datacube.metadata.layout

    val groupedAndMaskedByPolygon: RDD[(MultiPolygon, Iterable[(SpaceTimeKey, MultibandTile)])] = datacube.flatMap {
      case (key, tile: MultibandTile) =>
        val tileExtentAsPolygon: Polygon = toPolygon(layout.mapTransform(key.getComponent[SpatialKey]))
        // Filter the polygons that lie in this tile.
        val polygonsInTile: Seq[MultiPolygon] = polygonsBC.value.filter(polygon => tileExtentAsPolygon.intersects(polygon))
        // Mask this tile for every polygon.
        polygonsInTile.map { polygon =>
            val tileExtent: Extent = layout.mapTransform(key)
            val maskedTile = tile.mask(tileExtent, polygon)
            ((polygon), (key, maskedTile))
        }
    }.groupByKey()

    // For every polygon, stitch all tiles with the same date together into one tile,
    // then crop this tile using the polygon.
    val tilePerDateGroupedByPolygon: RDD[(MultiPolygon, Iterable[(Extent, Long, MultibandTile)])] = groupedAndMaskedByPolygon.map {
      case (polygon, values) =>
        val valuesGroupedByDate: Map[ZonedDateTime, Iterable[(SpaceTimeKey, MultibandTile)]] = values.groupBy(_._1.time)
        // For every date, make one tile by stitching tiles together.
        val tilePerDate: Iterable[(Extent, Long, MultibandTile)] = valuesGroupedByDate.map {
          case (key, maskedTiles) =>
            // 1. Stitch.
            val tiles: Iterable[(SpatialKey, MultibandTile)] = maskedTiles.map(tile => (tile._1.spatialKey, tile._2))
            val raster: Raster[MultibandTile] = ContextSeq(tiles, layout).stitch()
            // 2. Crop.
            // Take the smallest grid-aligned extent that covers the polygon.
            // Clamp = false: ensures that tiles within the extent that do not exist in the raster show up as NoData.
            val alignedExtent = GeneralUtils.createAlignedGridExtent(raster.rasterExtent, polygon.extent).extent
            val cropOptions = Crop.Options(clamp = false, force = true)
            val croppedRaster: Raster[MultibandTile] = raster.crop(alignedExtent, cropOptions)
            // 3. Finally, mask out the polygon.
            val maskedTile = croppedRaster.tile.mapBands { (_index, t) =>
              if (!t.cellType.isFloatingPoint)
                throw new IllegalArgumentException("groupAndMaskByGeometry only supports floating point cell types.")
              val re = croppedRaster.rasterExtent
              if (useNoDataMask) {
                t.mask(re.extent, polygon)
              }
              else {
                val cellType = t.cellType.asInstanceOf[FloatCells with NoDataHandling]
                val result = FloatArrayTile.fill(maskValue.floatValue(), t.cols, t.rows, cellType)
                val options = Rasterizer.Options.DEFAULT
                polygon.foreach(re, options)({ (col: Int, row: Int) =>
                  result.setDouble(col, row, t.getDouble(col, row))
                })
                result
              }
            }
            (croppedRaster.extent, maskedTiles.head._1.instant, maskedTile)
        }.toList
        (polygon, tilePerDate)
    }

    tilePerDateGroupedByPolygon
  }

  def mergeGroupedByGeometry(tiles: RDD[(MultiPolygon, Iterable[(Extent, Long, MultibandTile)])], metadata: TileLayerMetadata[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val keyedByTemporalExtent: RDD[(TemporalProjectedExtent, MultibandTile)] = tiles.flatMap {
      case (_polygon, polygonTiles: Iterable[(Extent, Long, MultibandTile)]) =>
        polygonTiles.map { case (extent, instant, multibandTile) =>
          val projectedExtent: ProjectedExtent = ProjectedExtent(extent, metadata.crs)
          (TemporalProjectedExtent(projectedExtent, instant), multibandTile)
        }
    }
    val keyedBySpatialKey: RDD[(SpaceTimeKey, MultibandTile)] = keyedByTemporalExtent.tileToLayout(metadata)
    ContextRDD(keyedBySpatialKey, metadata)
  }



  def mapInstantToInterval(datacube:MultibandTileLayerRDD[SpaceTimeKey], intervals:java.lang.Iterable[String], labels:java.lang.Iterable[String]) :MultibandTileLayerRDD[SpaceTimeKey] = {
    val timePeriods: Seq[Iterable[Instant]] = intervals.asScala.map(s => Instant.parse(s)).grouped(2).toList
    val periodsToLabels: Seq[(Iterable[Instant], String)] = timePeriods.zip(labels.asScala)
    val tilesByInterval: RDD[(SpaceTimeKey, MultibandTile)] = datacube.flatMap { case (key, tile) =>
      val instant = key.time.toInstant
      val spatialKey = key.spatialKey
      val labelsForKey = periodsToLabels
        .filter { case (interval, _) =>
          val iterator = interval.iterator
          val leftBound = iterator.next()
          val rightBound = iterator.next()
          (leftBound.isBefore(instant) && rightBound.isAfter(instant)) || leftBound.equals(instant)
        }
        .map { case (_, label) => ZonedDateTime.parse(label) }

      labelsForKey.map(l => (SpaceTimeKey(spatialKey, TemporalKey(l)), tile))
    }
    return ContextRDD(tilesByInterval, datacube.metadata)

  }

  def aggregateTemporal(datacube:MultibandTileLayerRDD[SpaceTimeKey], intervals:java.lang.Iterable[String],labels:java.lang.Iterable[String], scriptBuilder:OpenEOProcessScriptBuilder,context: java.util.Map[String,Any]) :MultibandTileLayerRDD[SpaceTimeKey] = {
    return aggregateTemporal(datacube, intervals, labels, scriptBuilder, context, true)
  }
  def aggregateTemporal(datacube:MultibandTileLayerRDD[SpaceTimeKey], intervals:java.lang.Iterable[String],labels:java.lang.Iterable[String], scriptBuilder:OpenEOProcessScriptBuilder,context: java.util.Map[String,Any], reduce:Boolean ) :MultibandTileLayerRDD[SpaceTimeKey] = {
    val incomingIndex: Option[PartitionerIndex[SpaceTimeKey]] = maybePartitionerIndex(datacube)
    if(reduce) {
      datacube.sparkContext.setCallSite(s"aggregate_temporal ${incomingIndex}  ${intervals.toString.slice(0,100)}...")
    }else{
      datacube.sparkContext.setCallSite(s"apply_neighborhood over time intervals on ${incomingIndex}")
    }
    val timePeriods: Seq[Iterable[Instant]] = intervals.asScala.map(s => Instant.parse(s)).grouped(2).toList
    val labelsDates = labels.asScala.map(ZonedDateTime.parse(_))
    val periodsToLabels: Seq[(Iterable[Instant], String)] = timePeriods.zip(labels.asScala)

    val filteredCube = filterNegativeSpatialKeys(datacube)

    val keys = findPartitionerSpatialKeys(filteredCube).map(_.filter(k => k.row >= 0 && k.col >= 0))
    val allPossibleKeys: immutable.Seq[SpatialKey] = keys match {
      case Some(spatialKeys) if spatialKeys.nonEmpty =>
        spatialKeys.distinct.toList
      case _ =>
        filteredCube.metadata.tileBounds
          .coordsIter
          .map { case (x, y) => SpatialKey(x, y) }
          .toList
    }

    val allPossibleSpacetime = allPossibleKeys.flatMap(x => labelsDates.map(y => (SpaceTimeKey(x, TemporalKey(y)), null)))
    val theNewKeys = allPossibleSpacetime.map(_._1).toArray

    val index: PartitionerIndex[SpaceTimeKey] = keys match {
      case Some(_) =>
        incomingIndex match {
          case Some(byTile: ByTileSpacetimePartitioner) =>
            byTile
          case _ =>
            maybeBandCount(datacube) match {
              case Some(bandCount) if reduce =>
                val estimatedSize = timePeriods.length * bandCount * datacube.metadata.tileLayout.tileSize * datacube.metadata.cellType.bytes
                logger.info(s"aggregate_temporal: estimated target partition size of ${estimatedSize / (1024.0 * 1024.0)} MB")
                if (estimatedSize / (1024 * 1024) < 3) {
                  new ByTileSpacetimePartitioner(Some(allPossibleKeys.toArray))
                } else {
                  getPartitionerIndexForMaxPartitionSize(bandCount, datacube.metadata.tileLayout.tileSize, datacube.metadata.cellType.bits, 100.0)
                }
              case _ =>
                new SparseSpaceTimePartitioner(theNewKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 4)).distinct.sorted, 4, Some(theNewKeys))
            }
        }
      case None =>
        incomingIndex match {
          case Some(idx @ (_: SparseSpaceOnlyPartitioner | _: ByTileSpacetimePartitioner)) =>
            idx //a space only partitioner does not care about time, so can be reused as-is
          case _ =>
            maybeBandCount(datacube)
              .map(getPartitionerIndexForMaxPartitionSize[SpaceTimeKey](_, datacube.metadata.tileLayout.tileSize, datacube.metadata.cellType.bits, 100.0))
              .getOrElse(SpaceTimeByMonthPartitioner)
        }
    }

    val allKeys = allPossibleSpacetime.map(_._1)
    val minKey = allKeys.reduce((a,b)=>SpaceTimeKey.Boundable.minBound(a,b))
    val maxKey = allKeys.reduce((a,b)=>SpaceTimeKey.Boundable.maxBound(a,b))
    val newBounds : Bounds[SpaceTimeKey] = new KeyBounds(minKey,maxKey)
    logger.info(s"aggregate_temporal on ${incomingIndex} results in ${allPossibleSpacetime.size} keys, using partitioner index: ${index} with bounds ${newBounds}" )
    val partitioner: SpacePartitioner[SpaceTimeKey] = SpacePartitioner[SpaceTimeKey](newBounds)(implicitly,implicitly, index)


    val sc = SparkContext.getOrCreate()

    val allKeysRDD: RDD[(SpaceTimeKey, Null)] = sc.parallelize(allPossibleSpacetime)


    def mapToNewKey(tuple: (SpaceTimeKey, MultibandTile)): Seq[(SpaceTimeKey, (SpaceTimeKey, MultibandTile))] = {
      val (key, _) = tuple
      val instant = key.time.toInstant
      val spatialKey = key.spatialKey
      val labelsForKey = periodsToLabels
        .filter { case (interval, _) =>
          val iterator = interval.iterator
          val leftBound = iterator.next()
          val rightBound = iterator.next()
          (leftBound.isBefore(instant) && rightBound.isAfter(instant)) || leftBound.equals(instant)
        }
        .map { case (_, label) => ZonedDateTime.parse(label) }

      labelsForKey.map(l => (SpaceTimeKey(spatialKey, TemporalKey(l)), tuple))
    }


    val function = scriptBuilder.inputFunction.asInstanceOf[OpenEOProcess]
    val outputCellType = scriptBuilder.getOutputCellType()
    def aggregateTiles(tiles: Iterable[(SpaceTimeKey,MultibandTile)]) = {
      val theContext = context.asScala.toMap + ("array_labels"->tiles.map(_._1.time.format(DateTimeFormatter.ISO_INSTANT)))
      val tilesFunction = function.apply(theContext)
      val aTile = firstTile(tiles.map(_._2))
      val resultTiles: mutable.ArrayBuffer[Tile] = mutable.ArrayBuffer[Tile]()
      for (b <- 0 until aTile.bandCount) {
        val temporalTile = MultibandTile(tiles.map(_._2.band(b)))
        val aggregatedTiles: Seq[Tile] = tilesFunction(temporalTile.bands)
        resultTiles += aggregatedTiles.head

      }
      MultibandTile(resultTiles)

    }

    val tilesByInterval: RDD[(SpaceTimeKey, MultibandTile)] =
      if(reduce) {
        val canAggregatePerPartition = datacube.partitioner.exists {
          case sp: SpacePartitioner[_] => sp.index match {
            case _: SparseSpaceOnlyPartitioner | _: ByTileSpacetimePartitioner => true
            case _ => false
          }
          case _ => false
        }
        if (canAggregatePerPartition) {
          filteredCube.mapPartitions(elements =>{
            val byNewKey= elements.flatMap(mapToNewKey).to(LazyList).groupBy(_._1)
            byNewKey.view.mapValues(v=>aggregateTiles(v.map(_._2))).iterator
          },preservesPartitioning = true)
        }else{
          filteredCube.flatMap(tuple => {
            mapToNewKey(tuple)
          }).groupByKey(partitioner).mapValues( aggregateTiles)
        }
      }else{
        filteredCube.flatMap(tuple => {
          mapToNewKey(tuple)
        }).groupByKey(partitioner).flatMap( t => {
          val applyToTimeseries: Iterable[(SpaceTimeKey, MultibandTile)] => Map[SpaceTimeKey, MultibandTile] = createTemporalCallback(function,context.asScala.toMap, datacube.metadata.cellType)
          applyToTimeseries(t._2)
        })

      }

    val cols = filteredCube.metadata.tileLayout.tileCols
    val rows = filteredCube.metadata.tileLayout.tileRows
    val cellType = datacube.metadata.cellType


    val filledRDD: RDD[(SpaceTimeKey, MultibandTile)] = {
      if(reduce) {
        val bandCount = RDDBandCount(datacube)
        tilesByInterval.rightOuterJoin(allKeysRDD,partitioner).mapValues(_._1.getOrElse(
          {
            logger.debug(s"Adding EmptyMultibandTile")
            new EmptyMultibandTile(cols, rows, cellType, bandCount)}
        ))
      }else{
        tilesByInterval
      }
    }
    val metadata = if(reduce) datacube.metadata.copy(bounds = newBounds,cellType = outputCellType) else datacube.metadata.copy(cellType = outputCellType)
    sc.clearCallSite()
    val aggregatedCube = ContextRDD(filledRDD, metadata)
    aggregatedCube.name = s"aggregate_temporal of $datacube.name"
    return aggregatedCube
  }

  def mapBands(datacube:MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder:OpenEOProcessScriptBuilder, context: java.util.Map[String,Any] = new util.HashMap[String, Any]()): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]]= {
    mapBandsGeneric(datacube,scriptBuilder,context)
  }

  def mapBandsGeneric[K:ClassTag](datacube:MultibandTileLayerRDD[K], scriptBuilder:OpenEOProcessScriptBuilder, context: java.util.Map[String,Any]): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]]={
    val function = if (context.isEmpty) {
      scriptBuilder.generateFunction()
    } else {
      scriptBuilder.generateFunction(context.asScala.toMap)
    }
    return ContextRDD(new org.apache.spark.rdd.PairRDDFunctions[K,MultibandTile](datacube).mapValues(tile => {

      val resultTiles = function(tile.bands)
      if(resultTiles.exists(!_.isNoDataTile)){
        MultibandTile(resultTiles)
      }else{
        new EmptyMultibandTile(tile.cols,tile.rows,resultTiles.head.cellType,resultTiles.length)
      }

    }),datacube.metadata.copy(cellType = scriptBuilder.getOutputCellType()))
  }

  /**
   * Fails the first attempt of the Spark stage that evaluates this datacube, to test recovery from failures.
   *
   * Only the first attempt of the task for the given partition in stage attempt 0
   * (see [[org.apache.spark.scheduler.StageInfo#attemptNumber]]) fails: it calls System.exit, which kills a single
   * executor. Spark then reschedules the lost tasks and recomputes the shuffle output that was stored on that
   * executor; retried attempts pass the data through unchanged.
   * Each Spark stage that evaluates the datacube starts again at attempt 0, so it fails once per such stage.
   *
   * In local mode the executor runs inside the driver JVM, so exiting would stop the whole application. There, the
   * task throws a [[FailOnceException]] instead, which makes Spark retry the task. This requires task retries to be
   * enabled, e.g. with a `local[N,maxFailures]` master; a plain `local[N]` master does not retry failed tasks.
   *
   * @param partition index of the partition whose task fails, between 0 and the number of partitions - 1
   */
  def failOnce[K: ClassTag](datacube: MultibandTileLayerRDD[K], partition: Int = 0): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]] = {
    val numPartitions = datacube.getNumPartitions
    require(partition >= 0 && partition < numPartitions,
      s"failOnce: partition $partition is out of range, the datacube has $numPartitions partition(s)")

    datacube.withContext(_.mapPartitionsWithIndex({ (partitionIndex, tiles) =>
      val taskContext = TaskContext.get()
      // Only a single task fails, so only one executor is lost; its retry has a higher (stage or task) attempt number.
      if (partitionIndex == partition && taskContext.stageAttemptNumber() == 0 && taskContext.attemptNumber() == 0) {
        val executorId = SparkEnv.get.executorId
        if (executorId == "driver") {
          logger.warn(s"failOnce: failing attempt 0 of stage ${taskContext.stageId()} (partition $partitionIndex) with an exception, because this executor runs in the driver")
          throw new FailOnceException(s"failOnce: failing the first attempt of stage ${taskContext.stageId()} (partition $partitionIndex)")
        } else {
          logger.warn(s"failOnce: exiting executor $executorId during attempt 0 of stage ${taskContext.stageId()} (partition $partitionIndex)")
          System.exit(FailOnceExitCode)
        }
      }
      tiles
    }, preservesPartitioning = true))
  }

  def filterEmptyTile[K:ClassTag](datacube:MultibandTileLayerRDD[K]): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]]={
    datacube.withContext(_.filter(t => {
      val emptyTile = t._2.isInstanceOf[EmptyMultibandTile]
      if (emptyTile) {
        logger.debug("Filtering out empty tile")
      }
      !emptyTile
    }))
  }

  def vectorize[K: SpatialComponent: ClassTag](datacube: MultibandTileLayerRDD[K]): (Array[(String, Seq[PolygonFeature[Int]])], CRS) = {
    vectorize(datacube, tileSizeFactor = 4, overlap = 8)
  }

  /**
   * Vectorize implementation.
   * Rasters are retiled into tiles of (256 * tileSizeFactor) pixels with an overlap of `overlap` pixels on each side.
   * Each tile is vectorized separately, after which polygons with the same value (per date) are unioned,
   * so that polygons crossing tile borders are merged. The result is split again into one feature per polygon.
   * Only first band is taken into account, other bands are ignored.
   *
   * @param datacube
   * @param tileSizeFactor tile size in multiples of 256 pixels, by default 4
   * @param overlap        overlap in pixels between neighbouring tiles, by default 8
   * @return
   */
  def vectorize[K: SpatialComponent: ClassTag](datacube: MultibandTileLayerRDD[K], tileSizeFactor: Int = 4, overlap: Int = 8): (Array[(String, Seq[PolygonFeature[Int]])], CRS) = {
    val layout = datacube.metadata.layout
    val maxExtent = datacube.metadata.extent
    val newCols = Math.min(256L * tileSizeFactor, layout.cols).toInt
    val newRows = Math.min(256L * tileSizeFactor, layout.rows).toInt

    // Only keep the first band before retiling, to reduce shuffle size.
    val singleBandLayer: MultibandTileLayerRDD[K] = datacube.withContext(_.mapValues(t => MultibandTile(t.band(0))))
    val retiled = retileGeneric(singleBandLayer, newCols, newRows, overlap, overlap)
    val mapTransform = retiled.metadata.mapTransform
    val cellSize = retiled.metadata.cellSize
    // Perform the actual vectorization.
    val vectorizedValues: RDD[(K, Seq[PolygonFeature[Int]])] = retiled.map { case (key, tile) =>
      // Retiled tiles include the overlap, so the extent has to be expanded accordingly.
      val overlapExtent = mapTransform.keyToExtent(key.getComponent[SpatialKey])
        .expandBy(cellSize.width * overlap, cellSize.height * overlap)
      val polygons: Seq[PolygonFeature[Int]] =
        if (overlapExtent.intersects(maxExtent))
          Raster(tile.band(0), overlapExtent).crop(maxExtent, Crop.Options(force = true, clamp = true)).toVector()
        else
          Seq.empty
      (key, polygons)
    }
    // We don't require spatial partitioning for features, so we can group by (Time, Band) instead.
    // In the meantime we construct the feature ids as they will appear in the geojson file.
    val featuresWithId: RDD[(String, Seq[PolygonFeature[Int]])] = vectorizedValues.map(kv => {
      val bandStr = "band0"
      kv._1 match {
        case stk: SpaceTimeKey => (stk.time.format(DateTimeFormatter.ofPattern("yyyyMMdd")) + "_" + bandStr, kv._2.toIndexedSeq)
        case _ => (bandStr, kv._2.toIndexedSeq)
      }
    })
    val featuresWithIdGrouped: RDD[(String, Iterable[Seq[PolygonFeature[Int]]])] = featuresWithId.groupByKey()
    // Merge polygons that were split over (overlapping) tiles, this is done on the executors.
    val featuresWithIdGroupedFlat: RDD[(String, Seq[PolygonFeature[Int]])] = featuresWithIdGrouped.mapValues(features => mergeVectorizedFeatures(features.flatten.toIndexedSeq))
    val sortedFeaturesWithIdGroupedFlat = featuresWithIdGroupedFlat.collect().sortBy(_._1)
    return (sortedFeaturesWithIdGroupedFlat, datacube.metadata.crs)
  }

  def featuresToGeojson(features: Array[(String, Seq[PolygonFeature[Int]])], crs: CRS): Json = {
    // Add index to each feature id, so final id will be 'date_band_index'.
    val geojsonFeaturesWithId: Array[Json] = features.flatMap((v) => {
      val key: String = v._1 // (Time, Band) key.
      // Geojson lists properties as a map.
      val feats: Seq[PolygonFeature[Map[String,Int]]] = v._2.map(_.mapData(v => immutable.Map("value" -> v)))
      feats.zipWithIndex.map({case (f,i) => f.asJson.deepMerge(Json.obj("id" -> (key + "_" + i).asJson))})
    })
    // Add bbox to top level.
    val bboxOption = features.flatMap(_._2).map(_.geom.extent).reduceOption(_ combine _)
    val jsonWithBbox = bboxOption match {
      case Some(bbox) =>
        Json.obj(
          "type" -> "FeatureCollection".asJson,
          "bbox" -> Extent.listEncoder(bbox),
          "features" -> geojsonFeaturesWithId.asJson
        )
      case _ =>
        Json.obj(
          "type" -> "FeatureCollection".asJson,
          "features" -> geojsonFeaturesWithId.asJson
        )
    }
    // Add epsg to top level.
    val epsg = "epsg:"+ crs.epsgCode.get
    val crs_json = _root_.io.circe.parser.parse("""{"crs":{"type":"name","properties":{"name":"THE_CRS"}}}""".replace("THE_CRS",epsg))
    val jsonWithCRS: Json = jsonWithBbox.deepMerge(crs_json.toOption.get)
    jsonWithCRS
  }

  def vectorize(datacube:Object, outputFile:String): Unit = {
    val (features: Array[(String, Seq[PolygonFeature[Int]])], crs: CRS) = datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        vectorize(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]  =>
        vectorize(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
      case _ => throw new IllegalArgumentException("Unsupported rdd type to vectorize: ${rdd}")
    }
    val json = featuresToGeojson(features,crs)
    Files.write(Paths.get(outputFile), json.toString().getBytes(StandardCharsets.UTF_8))
  }

  def applySpacePartitioner(datacube: RDD[(SpaceTimeKey, MultibandTile)], keyBounds: KeyBounds[SpaceTimeKey]): RDD[(SpaceTimeKey, MultibandTile)] = {
    datacube.partitionBy( SpacePartitioner(keyBounds))
  }

  def applySparseSpacetimePartitioner(datacube: RDD[(SpaceTimeKey, MultibandTile)],  keys: util.List[SpaceTimeKey],indexReduction:Int): RDD[(SpaceTimeKey, MultibandTile)] = {
    val scalaKeys = keys.asScala
    implicit val newIndex: PartitionerIndex[SpaceTimeKey] = new SparseSpaceTimePartitioner(scalaKeys.map(SparseSpaceTimePartitioner.toIndex(_,indexReduction)).distinct.sorted.toArray,indexReduction,theKeys = Some(scalaKeys.toArray) )
    val bounds = KeyBounds(scalaKeys.min,scalaKeys.max)
    val partitioner = SpacePartitioner[SpaceTimeKey](bounds)(implicitly,implicitly,newIndex)
    datacube.partitionBy( partitioner)
  }

  private def outerJoin[K: Boundable: PartitionerIndex: ClassTag,
    M: GetComponent[*, Bounds[K]],
    M1: GetComponent[*, Bounds[K]]
  ](leftCube: RDD[(K, MultibandTile)] with Metadata[M], rightCube: RDD[(K, MultibandTile)] with Metadata[M1]): RDD[(K, (Option[MultibandTile], Option[MultibandTile]))] with Metadata[Bounds[K]] = {

    val kbLeft: Bounds[K] = leftCube.metadata.getComponent[Bounds[K]]
    val kbRight: Bounds[K] = rightCube.metadata.getComponent[Bounds[K]]
    val kb: Bounds[K] = kbLeft.combine(kbRight)

    val leftCount = maybeBandCount(leftCube)
    val rightCount = maybeBandCount(rightCube)
    //fairly arbitrary heuristic if we're going to create a cube with a high number of bands
    val manyBands = leftCount.getOrElse(1) + rightCount.getOrElse(1) > 25

    val part: SpacePartitioner[K] = (leftCube.partitioner, rightCube.partitioner) match {
      case (Some(leftPart: SpacePartitioner[_]), Some(rightPart: SpacePartitioner[_])) =>
        val leftTyped = leftPart.asInstanceOf[SpacePartitioner[K]]
        val rightTyped = rightPart.asInstanceOf[SpacePartitioner[K]]
        logger.info(s"Merging cubes with spatial indices: ${leftTyped.index} - ${rightTyped.index}")
        (leftTyped.index, rightTyped.index) match {
          case (leftIdx: SparseSpaceTimePartitioner, rightIdx: SparseSpaceTimePartitioner)
              if leftIdx.hasSameIndexReduction(rightIdx) =>
            val newIndices: Array[BigInt] = (leftIdx.indices ++ rightIdx.indices).distinct.sorted
            implicit val newIndex: PartitionerIndex[K] = new SparseSpaceTimePartitioner(newIndices, leftIdx.indexReduction).asInstanceOf[PartitionerIndex[K]]
            SpacePartitioner[K](kb)(implicitly, implicitly, newIndex)
          case (leftIdx: SparseSpaceOnlyPartitioner, rightIdx: SparseSpaceOnlyPartitioner) if leftIdx == rightIdx =>
            val newIndices: Array[BigInt] = (leftIdx.indices ++ rightIdx.indices).distinct.sorted
            implicit val newIndex: PartitionerIndex[K] = new SparseSpaceOnlyPartitioner(newIndices, leftIdx.indexReduction).asInstanceOf[PartitionerIndex[K]]
            SpacePartitioner[K](kb)(implicitly, implicitly, newIndex)
          case (ByTileSpatialPartitioner, ByTileSpatialPartitioner) =>
            leftTyped
          case (leftIdx: ByTileSpacetimePartitioner, rightIdx: ByTileSpacetimePartitioner)
              if leftIdx == rightIdx && leftTyped.bounds == kb =>
            leftTyped
          case (leftIdx: ByTileSpacetimePartitioner, rightIdx: ByTileSpacetimePartitioner) =>
            val reduction = math.min(leftIdx.indexReduction, rightIdx.indexReduction)
            val newIndex: PartitionerIndex[K] = (leftIdx.spatialKeys, rightIdx.spatialKeys) match {
              case (Some(leftKeys), Some(rightKeys)) =>
                new ByTileSpacetimePartitioner(Some((rightKeys ++ leftKeys).distinct.sorted), indexReduction = reduction).asInstanceOf[PartitionerIndex[K]]
              case _ =>
                new ByTileSpacetimePartitioner(indexReduction = reduction).asInstanceOf[PartitionerIndex[K]]
            }
            SpacePartitioner[K](kb)(implicitly, implicitly, newIndex)
          case (leftIdx: ConfigurableSpaceTimePartitioner, rightIdx) if leftIdx == rightIdx =>
            leftTyped
          case (leftIdx: ConfigurableSpatialPartitionerReduceZ, rightIdx) if leftIdx == rightIdx =>
            logger.info(s"Using ConfigurableSpatialPartitionerReduceZ with indexReduction: ${leftIdx.indexReduction}")
            leftTyped
          case (leftIdx: SparseSpatialPartitioner, rightIdx: SparseSpatialPartitioner) if leftIdx == rightIdx =>
            val newIndices: Array[BigInt] = (leftIdx.indices ++ rightIdx.indices).distinct.sorted
            implicit val newIndex: PartitionerIndex[K] = new SparseSpatialPartitioner(newIndices, leftIdx.indexReduction).asInstanceOf[PartitionerIndex[K]]
            SpacePartitioner[K](kb)(implicitly, implicitly, newIndex)
          case _ =>
            SpacePartitioner[K](kb)
        }
      case _ =>
      // At least one partitioner is undefined.
      logger.info(s"Merging cubes with partitioners: ${leftCube.partitioner} - ${rightCube.partitioner} - many band case detected: $manyBands")
      if(manyBands) {
        val index: PartitionerIndex[K] = getManyBandsIndexGeneric[K]()
        SpacePartitioner[K](kb)(implicitly,implicitly,index)
      } else {
        val nrBands = leftCount.getOrElse(10) + rightCount.getOrElse(10)
        val outputCellType = cellTypeUnionWithNoData(maybeCellType(leftCube).getOrElse(DoubleCellType), maybeCellType(rightCube).getOrElse(DoubleCellType))
        val tileSize = maybeTileSize(leftCube).getOrElse(128 * 128)
        val newIndex = getPartitionerIndexForMaxPartitionSize[K](nrBands, tileSize, outputCellType.bits)
        SpacePartitioner[K](kb)(implicitly, implicitly, newIndex)
      }
    }

    val joinRdd =
      new CoGroupedRDD[K](List(part(leftCube), part(rightCube)), part)
        .flatMapValues { case Array(l, r) =>
          if (l.isEmpty)
            for (v <- r.iterator) yield (None, Some(v))
          else if (r.isEmpty)
            for (v <- l.iterator) yield (Some(v), None)
          else
            for (v <- l.iterator; w <- r.iterator) yield (Some(v), Some(w))
        }.asInstanceOf[RDD[(K, (Option[MultibandTile], Option[MultibandTile]))]]

    ContextRDD(joinRdd, part.bounds)
  }

  def getManyBandsIndexGeneric[K]()(implicit t:ClassTag[K]):PartitionerIndex[K] = {
    import reflect.ClassTag
    val spacetimeKeyTag = classOf[SpaceTimeKey]
    val index: PartitionerIndex[K] = t match {
      case strtag if strtag == ClassTag(spacetimeKeyTag) => SpaceTimeByMonthPartitioner.asInstanceOf[PartitionerIndex[K]]
      case _ => ByTileSpatialPartitioner.asInstanceOf[PartitionerIndex[K]]
    }
    index
  }

  def maybeBandCount[K](cube: RDD[(K, MultibandTile)]): Option[Int] = cube match {
    case openEOCube: OpenEORasterCube[_] if openEOCube.openEOMetadata.bandCount > 0 =>
      val count = openEOCube.openEOMetadata.bandCount
      logger.info(s"Computed band count ${count} from metadata of ${cube}")
      Some(count)
    case _ =>
      None
  }

  def maybeCellType[K](cube: RDD[(K, MultibandTile)]): Option[CellType] = cube match {
    case withMeta: Metadata[_] =>
      withMeta.metadata match {
        case tlm: TileLayerMetadata[_] => Some(tlm.cellType)
        case _ => None
      }
    case _ => None
  }

  def maybeTileSize[K](cube: RDD[(K, MultibandTile)]): Option[Int] = cube match {
    case withMeta: Metadata[_] =>
      withMeta.metadata match {
        case tlm: TileLayerMetadata[_] => Some(tlm.tileLayout.tileSize)
        case _ => None
      }
    case _ => None
  }

  /**
   * Get band count used in RDD (each tile in RDD should have same band count)
   */
  def RDDBandCount[K](cube: MultibandTileLayerRDD[K]): Int = {
    // For performance reasons we only check a small subset of tile band counts
    maybeBandCount(cube).getOrElse({
      logger.info(s"Computing number of bands in cube: ${cube.metadata}")
      val counts = cube.take(3).map({ case (k, t) => t.bandCount }).distinct

      if (counts.length == 0) {
        if (cube.isEmpty())
          logger.info("This cube is empty, no band count.")
        else
          logger.info("This cube is not empty, but could not determine band count.")
        1
      }else{
        if (counts.length != 1) {
          throw new IllegalArgumentException("Cube doesn't have single consistent band count across tiles: [%s]".format(counts.mkString(", ")))
        }
        counts(0)
      }
    })
  }

  def filterNegativeSpatialKeys(data: (Int, MultibandTileLayerRDD[SpaceTimeKey])):(Int, MultibandTileLayerRDD[SpaceTimeKey]) = {
    (data._1,filterNegativeSpatialKeys(data._2))
  }

  def filterNegativeSpatialKeys_spatial(data: (Int, MultibandTileLayerRDD[SpatialKey])):(Int, MultibandTileLayerRDD[SpatialKey]) = {
    (data._1,filterNegativeSpatialKeys(data._2))
  }

  /**
   * Negative spatial keys are not normal, but can occur when a datacube is resampled into a higher resolution.
   * These negative keys are cropped out in any case when the final result is generated, so we preemptively filter them
   * because they are not supported by Space Partitioner indices.
   *
   * For example: take AGERA5 datacube, resample to Sentinel-2 (10m) -> negative indices occur
   * @param data
   * @tparam K
   * @return
   */
  def filterNegativeSpatialKeys[K: SpatialComponent: ClassTag
  ](data: MultibandTileLayerRDD[K]):MultibandTileLayerRDD[K] = {
    val filtered = data.filter( tuple => {
      val sKey =
        tuple._1 match {
          case key: SpatialKey =>
            key
          case key:SpaceTimeKey =>
            key.spatialKey
          case key: Any =>
            throw new IllegalArgumentException(s"Unsupported key type: $key")
        }
      if(sKey.col<0 || sKey.row<0){
        logger.debug("Preemptively filtering negative spatial key: " + sKey)
        false
      }else{
        true
      }
    })
    logger.info("Keybounds before preemptive filtering: " + data.metadata.bounds)
    val minKey = data.metadata.bounds.get.minKey
    val minSpatial: SpatialKey = minKey.getComponent[SpatialKey]
    if (minSpatial.col < 0 || minSpatial.row < 0) {
      logger.warn(s"Filtering tiles with negative spatial keys: key bounds ${data.metadata.bounds} extend beyond the layout")
    }
    val res = minKey.setComponent[SpatialKey](SpatialKey(math.max(0,minSpatial._1),math.max(0,minSpatial._2)))
    val newBounds = KeyBounds(res, data.metadata.bounds.get.maxKey)
    logger.info("Keybounds after preemptive filtering: " + newBounds)
    val result = ContextRDD(filtered, data.metadata.copy(bounds = newBounds))
    data match {
      case openEOCube: OpenEORasterCube[_] =>
        new OpenEORasterCube[K](result, result.metadata, openEOCube.openEOMetadata)
      case _ =>
        result
    }
  }

  def transformSparseSpaceTimePartition(keys: Option[Array[SpaceTimeKey]],
                                        dataLayout: TileLayerMetadata[SpaceTimeKey],
                                        targetLayout: TileLayerMetadata[SpaceTimeKey],
                                        indexReduction: Int,
                                       ):Option[SparseSpaceTimePartitioner]= {
    if (keys.isEmpty) return None
    val spaceTimeKeys = keys.get.flatMap(key => {
      val extent = dataLayout(key.spatialKey)
      val targetExtent = { //reproject extent in source CRS to target CRS via ProjectedExtent
        ProjectedExtent(extent, dataLayout.crs).reproject(targetLayout.crs)
      }
      val targetBounds = targetLayout(targetExtent).coordsIter.toSeq
      targetBounds.map(spatialComponent => {
        SpaceTimeKey(spatialKey = SpatialKey(spatialComponent._1,spatialComponent._2), temporalKey = key.temporalKey)
      })
    }).distinct
    val indices = spaceTimeKeys.map(SparseSpaceTimePartitioner.toIndex(_,indexReduction = indexReduction)).distinct.sorted
    Some(new SparseSpaceTimePartitioner(indices,indexReduction,Some(spaceTimeKeys)))
  }

  private def remapSpatialKeysToTarget(
    keys: Array[SpatialKey],
    dataMetadata: TileLayerMetadata[SpaceTimeKey],
    targetMetadata: TileLayerMetadata[SpaceTimeKey]
  ): Array[SpatialKey] = {
    val remap = org.openeo.geotrellis.reproject.TileRDDReproject.spatialKeyRemapper(
      dataMetadata.layout, dataMetadata.crs, targetMetadata.layout, targetMetadata.crs
    )
    keys.distinct.flatMap(remap).filter(k => k.col >= 0 && k.row >= 0).distinct
  }

  def constructCompatibleTargetPartitioner(dataPartitioner: Option[Partitioner], partitionerTarget: Option[Partitioner], dataMetadata: TileLayerMetadata[SpaceTimeKey], targetMetadata: TileLayerMetadata[SpaceTimeKey]): Option[Partitioner] = {
    partitionerTarget match {
      case Some(targetPart: SpacePartitioner[_]) =>
        val index = targetPart.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index
        val dataIndexOpt: Option[PartitionerIndex[_]] = dataPartitioner.collect {
          case dataPart: SpacePartitioner[_] => dataPart.index
        }
        val theIndex: PartitionerIndex[SpaceTimeKey] = index match {
          case partitioner: SparseSpaceTimePartitioner =>
            dataIndexOpt match {
              case Some(dataIndex: SparseSpaceTimePartitioner) =>
                transformSparseSpaceTimePartition(dataIndex.theKeys, dataMetadata, targetMetadata, partitioner.indexReduction)
                  .getOrElse(new ConfigurableSpaceTimePartitioner(partitioner.indexReduction))
              case _ => new ConfigurableSpaceTimePartitioner(partitioner.indexReduction)
            }
          case partitioner: ByTileSpacetimePartitioner if partitioner.theKeys.nonEmpty =>
            val remappedKeys = dataIndexOpt.collect {
              case provider: SpatialKeysProvider => provider.spatialKeys
            }.flatten
              .map(remapSpatialKeysToTarget(_, dataMetadata, targetMetadata))
              .filter(_.nonEmpty)
            remappedKeys match {
              case Some(keys) => new ByTileSpacetimePartitioner(Some(keys), partitioner.indexReduction)
              case None => new ByTileSpacetimePartitioner(indexReduction = partitioner.indexReduction)
            }
          case partitioner: SparseSpaceOnlyPartitioner =>
            val remappedSpaceTimeKeys = dataIndexOpt.collect {
              case dataIndex: SparseSpaceOnlyPartitioner => dataIndex.theKeys
              case dataIndex: SparseSpaceTimePartitioner => dataIndex.theKeys
            }.flatten.map { keys =>
              val remappedSpatial = keys.map(_.spatialKey).distinct.map { sk =>
                sk -> remapSpatialKeysToTarget(Array(sk), dataMetadata, targetMetadata)
              }.toMap
              keys.flatMap(k => remappedSpatial(k.spatialKey).map(SpaceTimeKey(_, k.time))).distinct
            }.filter(_.nonEmpty)
            remappedSpaceTimeKeys match {
              case Some(keys) =>
                val indices = keys.map(SparseSpaceOnlyPartitioner.toIndex(_, partitioner.indexReduction)).distinct.sorted
                new SparseSpaceOnlyPartitioner(indices, partitioner.indexReduction, Some(keys))
              case None =>
                val remappedSpatialKeys = dataIndexOpt.collect {
                  case provider: SpatialKeysProvider => provider.spatialKeys
                }.flatten
                  .map(remapSpatialKeysToTarget(_, dataMetadata, targetMetadata))
                  .filter(_.nonEmpty)
                remappedSpatialKeys match {
                  case Some(keys) =>
                    val indices = keys.map(SparseSpaceOnlyPartitioner.toIndex(_, partitioner.indexReduction)).distinct.sorted
                    new SparseSpaceOnlyPartitioner(indices, partitioner.indexReduction, None)
                  case None =>
                    new ByTileSpacetimePartitioner(indexReduction = partitioner.indexReduction)
                }
            }
          case _ =>
            index
        }
        Some(SpacePartitioner[SpaceTimeKey](targetMetadata.bounds)(implicitly, implicitly, theIndex))
      case _ =>
        partitionerTarget
    }
  }

  def resampleCubeSpatial(data: MultibandTileLayerRDD[SpaceTimeKey], target: MultibandTileLayerRDD[SpaceTimeKey], method:ResampleMethod): (Int, MultibandTileLayerRDD[SpaceTimeKey]) = {
    resampleCubeSpatial(data, target.metadata, target.partitioner, method)
  }

  def resampleCubeSpatial(data: MultibandTileLayerRDD[SpaceTimeKey], targetMetadata: TileLayerMetadata[SpaceTimeKey], targetPartitioner: Option[Partitioner], method:ResampleMethod): (Int, MultibandTileLayerRDD[SpaceTimeKey]) = {
    if(targetMetadata.crs.equals(data.metadata.crs) && targetMetadata.layout.equals(data.metadata.layout)) {
      logger.info(s"resample_cube_spatial: No resampling required for cube: ${data.metadata}")
      (0,data)
    }else{
      logger.info(s"resample_cube_spatial: input cube: ${this.cubeStatistics(data)}")
      //construct a partitioner that is compatible with data cube
      val partitioner = constructCompatibleTargetPartitioner(data.partitioner, targetPartitioner, data.metadata, targetMetadata)
      var bufferSize = 16
      if(method == NearestNeighbor && targetMetadata.crs == data.metadata.crs && targetMetadata.cellSize.resolution < data.metadata.cellSize.resolution) {
        //bufferSize 0 is cheaper, but can only be used under strict conditions, the current selection is rather strict to be safe, potentially can be relaxed
        bufferSize = 0
      }
      val reprojected = org.openeo.geotrellis.reproject.TileRDDReproject(data, targetMetadata.crs, Right(targetMetadata.layout), bufferSize, method, partitioner)
      filterNegativeSpatialKeys(reprojected)
    }
  }

  def resampleCubeSpatial_spacetime(data: MultibandTileLayerRDD[SpaceTimeKey],crs:CRS,layout:LayoutDefinition, method:ResampleMethod, partitioner:Partitioner): (Int, MultibandTileLayerRDD[SpaceTimeKey]) = {
    if(crs.equals(data.metadata.crs) && layout.equals(data.metadata.layout)) {
      logger.info(s"resample_cube_spatial: No resampling required for cube: ${data.metadata}")
      (0,data)
    }else if(partitioner==null) {
      logger.info(s"resample_cube_spatial: input cube: ${this.cubeStatistics(data)}")
      val repartitioned: MultibandTileLayerRDD[SpaceTimeKey] = repartitionBeforeResample(data, crs, layout)
      val reprojected = org.openeo.geotrellis.reproject.TileRDDReproject(repartitioned, crs, Right(layout), 16, method, spacePartitionerIfUnpartitioned(data))
      filterNegativeSpatialKeys(reprojected)
    }else{
      logger.info(s"resample_cube_spatial: input cube: ${this.cubeStatistics(data)}")
      val reprojected = org.openeo.geotrellis.reproject.TileRDDReproject(data, crs, Right(layout), 16, method, partitioner)
      filterNegativeSpatialKeys(reprojected)
    }
  }

  /**
   * Partitioner argument for operations that let Spark pick a HashPartitioner on an unpartitioned cube (TileRDDReproject,
   * bufferTiles): with a partitioned cube, None, so the operation reuses the partitioner of the cube (TileRDDReproject
   * converts it to the target layout itself). Without one, a SpacePartitioner (its default index) on the bounds of the cube.
   */
  private def spacePartitionerIfUnpartitioned[K: Boundable: PartitionerIndex: ClassTag](data: MultibandTileLayerRDD[K]): Option[Partitioner] =
    if (data.partitioner.isDefined) None else Some(SpacePartitioner(data.metadata.bounds))

  private def repartitionBeforeResample(cube: MultibandTileLayerRDD[SpaceTimeKey], targetCRS: CRS, targetLayout: LayoutDefinition):MultibandTileLayerRDD[SpaceTimeKey]  = {

    val resolutionFactor = toLayoutDefinition(cube.metadata).reproject(cube.metadata.crs, targetCRS).cellwidth / targetLayout.cellwidth
    val repartitionedCube =
      if (resolutionFactor > 20.0 ) {
        val newTileSizeMegaByte = cube.metadata.tileLayout.tileSize * resolutionFactor *resolutionFactor * cube.metadata.cellType.bits /(8*1024*1024)
        logger.info(s"resample_cube_spatial: Repartitioning cube with resolution factor: ${resolutionFactor}, estimated new tile size in MB: ${newTileSizeMegaByte}")

        val spatiallyGroupingIndex = new ConfigurableSpaceTimePartitioner(indexReduction = 0)
        val partitioner: Partitioner = new SpacePartitioner(cube.metadata.bounds)(implicitly, implicitly, spatiallyGroupingIndex)
        //regular partitionBy doesn't work because Partitioners appear to be equal while they're not
        cube.withContext(c=> new ShuffledRDD[SpaceTimeKey,MultibandTile,MultibandTile](c, partitioner))
      } else {
        cube
      }

    repartitionedCube
  }

  def resampleCubeSpatial_spatial(data: MultibandTileLayerRDD[SpatialKey], crs:CRS, layout:LayoutDefinition, method:ResampleMethod, partitioner:Partitioner): (Int, MultibandTileLayerRDD[SpatialKey]) = {
    try {
      if (crs.equals(data.metadata.crs) && layout.equals(data.metadata.layout)) {
        logger.info(s"resample_cube_spatial: No resampling required for cube: ${data.metadata}")
        (0, data)
      } else if (partitioner == null) {
        val reprojected = org.openeo.geotrellis.reproject.TileRDDReproject(data, crs, Right(layout), 16, method, spacePartitionerIfUnpartitioned(data))
        filterNegativeSpatialKeys_spatial(reprojected)
      } else {
        val reprojected = org.openeo.geotrellis.reproject.TileRDDReproject(data, crs, Right(layout), 16, method, partitioner)
        filterNegativeSpatialKeys_spatial(reprojected)
      }
    } catch {
      case e:GeoAttrsError => throw new IllegalStateException(s"Unexpected error during resample_cube_spatial or merge_cubes of a spatial cube (${data.name}) , resampling from: ${data.metadata.crs} / ${data.metadata.layout} to ${layout} / ${crs}")
      case e:Any => throw e
    }
  }

  /**
   * openEO process resample_cube_temporal: aligns the temporal dimension of `datacube` with the one of `target`, using
   * the nearest neighbor method. Ties are resolved by choosing the earlier timestamp.
   *
   * Without `validWithinDays`, every target timestamp gets the tiles of the nearest source timestamp, regardless of their
   * values, so a source timestamp can be assigned to multiple target timestamps.
   * With `validWithinDays`, each pixel (per band) gets the value of the nearest source timestamp within that many days
   * before or after the target timestamp for which it is valid (not no-data); if there is none, it is no-data. All target
   * timestamps are present in the result, also those without any source timestamp within `validWithinDays`; if the
   * cell type has no no-data value, it is then changed to one that has.
   *
   * The temporal labels of a cube are taken from the keys of its sparse partitioner if it has one, otherwise they are
   * collected from the cube's keys (which evaluates it).
   */
  def resampleCubeTemporal(datacube: MultibandTileLayerRDD[SpaceTimeKey], target: MultibandTileLayerRDD[SpaceTimeKey], validWithinDays: Option[Double] = None): MultibandTileLayerRDD[SpaceTimeKey] = {
    validWithinDays.foreach(days =>
      require(days >= 0 && !days.isInfinite, s"resample_cube_temporal: valid_within should be a non-negative number of days, got: $days"))

    def temporalLabels(cube: MultibandTileLayerRDD[SpaceTimeKey]): Array[Long] =
      findPartitionerKeys(cube)
        .map(_.map(_.instant).distinct)
        .getOrElse(cube.keys.map(_.instant).distinct().collect())
        .sorted

    val targetInstants = temporalLabels(target)
    val sourceInstants = if (targetInstants.isEmpty) Array.emptyLongArray else temporalLabels(datacube)
    if (targetInstants.isEmpty || sourceInstants.isEmpty || datacube.metadata.bounds.isEmpty) {
      logger.warn(s"resample_cube_temporal: no ${if (targetInstants.isEmpty) "target" else "source"} timestamps, returning an empty cube")
      return ContextRDD(datacube.sparkContext.emptyRDD[(SpaceTimeKey, MultibandTile)], datacube.metadata.copy(bounds = EmptyBounds: Bounds[SpaceTimeKey]))
    }

    // Candidates ordered by distance to the target timestamp, ties resolved by choosing the earlier timestamp.
    def byDistanceTo(t: Long): Ordering[Long] = Ordering.by((s: Long) => (math.abs(s - t), s))

    // both arrays are sorted and distinct: index of the first element >= x (lower) or > x (upper)
    def lowerBound(instants: Array[Long], x: Long): Int = {
      val i = java.util.Arrays.binarySearch(instants, x)
      if (i >= 0) i else -i - 1
    }
    def upperBound(instants: Array[Long], x: Long): Int = {
      val i = java.util.Arrays.binarySearch(instants, x)
      if (i >= 0) i + 1 else -i - 1
    }

    val targetsBySource: Map[Long, Array[Long]] = validWithinDays match {
      case None =>
        targetInstants
          .map { t =>
            val i = lowerBound(sourceInstants, t)
            val nearest =
              if (i == 0) sourceInstants(0)
              else if (i == sourceInstants.length) sourceInstants(i - 1)
              else byDistanceTo(t).min(sourceInstants(i - 1), sourceInstants(i))
            (nearest, t)
          }
          .groupBy(_._1).map { case (s, pairs) => (s, pairs.map(_._2)) }
      case Some(days) =>
        val windowMillis = math.round(days * 24 * 3600 * 1000)
        def saturatingAdd(a: Long, b: Long): Long = {
          val sum = a + b
          if (((a ^ sum) & (b ^ sum)) < 0) (if (a < 0) Long.MinValue else Long.MaxValue) else sum
        }
        sourceInstants
          .map(s => (s, targetInstants.slice(lowerBound(targetInstants, saturatingAdd(s, -windowMillis)), upperBound(targetInstants, saturatingAdd(s, windowMillis)))))
          .filter(_._2.nonEmpty)
          .toMap
    }
    logger.info(s"resample_cube_temporal: ${sourceInstants.length} source and ${targetInstants.length} target timestamps, valid_within: $validWithinDays")

    val spaceTimeBounds = datacube.metadata.bounds.get
    val newBounds = KeyBounds(
      SpaceTimeKey(spaceTimeBounds.minKey.spatialKey, TemporalKey(targetInstants.head)),
      SpaceTimeKey(spaceTimeBounds.maxKey.spatialKey, TemporalKey(targetInstants.last))
    )
    val incomingIndex = maybePartitionerIndex(datacube)
    val index: PartitionerIndex[SpaceTimeKey] = incomingIndex match {
      // these don't depend on time, so remain valid
      case Some(i @ (_: SparseSpaceOnlyPartitioner | _: ByTileSpacetimePartitioner)) => i
      case _ =>
        findPartitionerSpatialKeys(datacube).filter(_.nonEmpty) match {
          case Some(spatialKeys) =>
            val newKeys = spatialKeys.distinct.flatMap(sk => targetInstants.map(t => SpaceTimeKey(sk, TemporalKey(t))))
            new SparseSpaceTimePartitioner(newKeys.map(SparseSpaceTimePartitioner.toIndex(_, indexReduction = 4)).distinct.sorted, 4, Some(newKeys))
          case None =>
            maybeBandCount(datacube)
              .map(bandCount => getPartitionerIndexForMaxPartitionSize[SpaceTimeKey](bandCount, datacube.metadata.tileLayout.tileSize, datacube.metadata.cellType.bits, 100.0))
              .getOrElse(SpaceTimeByMonthPartitioner)
        }
    }
    val partitioner = SpacePartitioner[SpaceTimeKey](newBounds)(implicitly, implicitly, index)

    // target timestamps without a source timestamp within valid_within are kept, as no-data tiles
    val coveredTargets = targetsBySource.valuesIterator.flatten.toSet
    val uncoveredTargets = targetInstants.filterNot(coveredTargets.contains)
    // no-data tiles require a cell type with no-data: switch to one that can represent all values of the original
    val cellType = datacube.metadata.cellType match {
      case ct: NoNoData if uncoveredTargets.nonEmpty => if (ct.isFloatingPoint) ct.withDefaultNoData() else GeneralUtils.upgradeCellTypes(ct)
      case ct => ct
    }
    val source =
      if (cellType == datacube.metadata.cellType) datacube
      else datacube.mapValues(tile => if (tile.cellType == cellType) tile else tile.convert(cellType))

    val candidates: RDD[(SpaceTimeKey, (Long, MultibandTile))] = source.flatMap { case (key, tile) =>
      targetsBySource.getOrElse(key.instant, Array.emptyLongArray)
        .map(t => (SpaceTimeKey(key.spatialKey, TemporalKey(t)), (key.instant, tile)))
    }
    val candidatesWithNoData: RDD[(SpaceTimeKey, (Long, MultibandTile))] =
      if (uncoveredTargets.isEmpty) candidates
      else {
        val noDataTiles = source
          .map { case (key, tile) => (key.spatialKey, (tile.cols, tile.rows, tile.bandCount)) }
          .reduceByKey { (a, b) =>
            val (_, _, aBands) = a
            val (_, _, bBands) = b
            if (bBands > aBands) b else a
          }
          .flatMap { case (spatialKey, (cols, rows, bandCount)) =>
            uncoveredTargets.map(t => (SpaceTimeKey(spatialKey, TemporalKey(t)), (t, ArrayMultibandTile.empty(cellType, bandCount, cols, rows): MultibandTile)))
          }
        candidates.union(noDataTiles)
      }

    val resampled: RDD[(SpaceTimeKey, MultibandTile)] = validWithinDays match {
      case None =>
        // a single source timestamp per target timestamp, so there is at most one tile per key
        candidates.partitionBy(partitioner).mapValues(_._2)
      case Some(_) =>
        candidatesWithNoData.groupByKey(partitioner).map { case (key, sourceTiles) =>
          val ordered = sourceTiles.toSeq.sortBy(_._1)(byDistanceTo(key.instant)).map(_._2)
          val nonEmpty = ordered.filterNot(_.isInstanceOf[EmptyMultibandTile])
          // merge only fills the no-data cells of the left tile, so the nearest valid value per cell and band wins
          (key, if (nonEmpty.isEmpty) ordered.head else nonEmpty.reduceLeft(_ merge _))
        }
    }

    val result = ContextRDD(resampled, datacube.metadata.copy(cellType = cellType, bounds = newBounds: Bounds[SpaceTimeKey]))
    result.name = s"resample_cube_temporal of ${datacube.name}"
    result
  }

  /**
   * Merges a spacetime cube with a spatial cube.
   *
   * The metadata of the result covers the union of both cubes. The grid of the result (crs, cell size, tile size, grid
   * origin) is determined by the cube that was the left operand of merge_cubes: the spacetime cube (leftCube) if
   * swapOperands is false, the spatial cube (rightCube) if swapOperands is true. The temporal extent always comes from
   * the spacetime cube.
   */
  def mergeCubes_SpaceTime_Spatial(leftCube: MultibandTileLayerRDD[SpaceTimeKey], rightCube: MultibandTileLayerRDD[SpatialKey], operator:String, swapOperands:Boolean): ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = {
    val rightMd = rightCube.metadata
    val updatedMetadata = GeneralUtils.mergedMetadata(leftCube.metadata, rightMd, rightIsDominant = swapOperands)
    val targetCrs = updatedMetadata.crs
    val mergedLayout = updatedMetadata.layout

    val resampledLeft = resampleCubeSpatial(leftCube,updatedMetadata, leftCube.partitioner,NearestNeighbor)._2
    val rightPartitioner = mergeTargetSpatialPartitioner(rightCube.partitioner, rightMd, targetCrs, mergedLayout, GeneralUtils.toSpatialBounds(updatedMetadata.bounds))
    val resampledRight = resampleCubeSpatial_spatial(rightCube,targetCrs,mergedLayout,ResampleMethods.NearestNeighbor,rightPartitioner)._2
    checkMetadataCompatible(resampledLeft.metadata,resampledRight.metadata)

    // the keys of the right cube in the merged layout, if its partitioner has keys
    val rightKeys = findPartitionerSpatialKeys(resampledRight)
    val joined = fullOuterJoinSpacetimeSpatial(resampledLeft, resampledRight, rightKeys, updatedMetadata.bounds)
    // the left operand of merge_cubes comes first, both for the band order and for the overlap resolver
    if (swapOperands) mergeCubesGeneric(joined.mapValues(_.swap), operator, updatedMetadata, rightCube, leftCube)
    else mergeCubesGeneric(joined, operator, updatedMetadata, leftCube, rightCube)
  }

  /**
   * Full outer join of a spacetime cube with a spatial cube in the same layout: every key of `left` is kept, and the
   * tiles of `right` are replicated over all timestamps of `left`, also at spatial keys where `left` has no data.
   *
   * No Spark job is started to look up keys. The timestamps of `left` come from its sparse partitioner if it has
   * keys. Otherwise they are derived lazily from `left` after shuffling it, so that `left` is only evaluated once.
   *
   * The result is partitioned with a partitioner that covers the keys of both cubes, see [[fullOuterJoinPartitioner]].
   *
   * @param rightKeys    the spatial keys of `right`, if known without evaluating it (e.g. from its partitioner)
   * @param targetBounds bounds of the result: the spatial bounds cover both cubes, the temporal bounds those of `left`
   */
  private[geotrellis] def fullOuterJoinSpacetimeSpatial[T: ClassTag](left: MultibandTileLayerRDD[SpaceTimeKey],
                                                                     right: RDD[(SpatialKey, T)] with Metadata[TileLayerMetadata[SpatialKey]],
                                                                     rightKeys: Option[Array[SpatialKey]],
                                                                     targetBounds: Bounds[SpaceTimeKey]
                                                                    ): RDD[(SpaceTimeKey, (Option[MultibandTile], Option[T]))] = {
    val leftKeys = findPartitionerKeys(left)
    val timestamps = leftKeys.map(_.map(_.temporalKey).toSet)
    targetBounds match {
      // without left bounds, left is empty
      case EmptyBounds => left.mapValues(l => (Option(l), Option.empty[T]))
      case kb: KeyBounds[SpaceTimeKey] =>
        val partitioner = fullOuterJoinPartitioner(left.partitioner, leftKeys, rightKeys, right.metadata.bounds, timestamps, kb)
        logger.info(s"fullOuterJoinSpacetimeSpatial: partitioner ${left.partitioner.orNull} of ${left.name} -> ${partitioner.index} with ${partitioner.numPartitions} partitions, timestamps known: ${timestamps.isDefined}")
        timestamps match {
          case Some(ts) =>
            val rightAsSpacetime = right.flatMap { case (key, tile) => ts.iterator.map(t => (SpaceTimeKey(key, t), tile)) }
            alignPartitioning(left, partitioner).fullOuterJoin(rightAsSpacetime, partitioner)
          case None =>
            // Left is always shuffled here: the timestamps are read from the shuffle output, otherwise left would be evaluated twice.
            val shuffledLeft = new ShuffledRDD[SpaceTimeKey, MultibandTile, MultibandTile](left, partitioner)
            val timestampsRdd = shuffledLeft.map(_._1.temporalKey).distinct(1).glom()
            val rightAsSpacetime = timestampsRdd.cartesian(right).flatMap { case (ts, (key, tile)) => ts.iterator.map(t => (SpaceTimeKey(key, t), tile)) }
            shuffledLeft.fullOuterJoin(rightAsSpacetime, partitioner)
        }
    }
  }

  private val MAX_ENUMERATED_KEYS: Long = 1L << 20

  /**
   * Partitioner for the result of [[fullOuterJoinSpacetimeSpatial]], it needs to cover the keys of both cubes:
   * SpacePartitioner silently puts keys outside of its regions in an arbitrary partition, so the partitioner of `left`
   * can only be reused if the keys of `right` (replicated over the timestamps) are covered by it.
   *
   *  - sparse index with keys: extended with the keys of right, or with all keys within the bounds of right if its
   *    keys are unknown (the keys of the result are unknown then as well, unless they are all keys of left),
   *  - ByTileSpacetimePartitioner with keys: extended with the keys of right, or without keys if those are unknown,
   *  - indices that cover all keys within their bounds: the same index on the target bounds,
   *  - otherwise: a ConfigurableSpaceTimePartitioner on the target bounds.
   */
  private def fullOuterJoinPartitioner(leftPartitioner: Option[Partitioner], leftKeys: Option[Array[SpaceTimeKey]],
                                       rightKeys: Option[Array[SpatialKey]], rightBounds: Bounds[SpatialKey],
                                       timestamps: Option[Set[TemporalKey]], targetBounds: KeyBounds[SpaceTimeKey]): SpacePartitioner[SpaceTimeKey] = {
    def withIndex(index: PartitionerIndex[SpaceTimeKey]): SpacePartitioner[SpaceTimeKey] =
      SpacePartitioner[SpaceTimeKey](targetBounds)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), index)
    lazy val dense = withIndex(new ConfigurableSpaceTimePartitioner)

    def keysWithinRightBounds(maxKeys: Long): Option[Iterator[SpatialKey]] = rightBounds match {
      case EmptyBounds => Some(Iterator.empty)
      case KeyBounds(min, max) if (max.col - min.col + 1).toLong * (max.row - min.row + 1) <= maxKeys =>
        Some(for (col <- Iterator.range(min.col, max.col + 1); row <- Iterator.range(min.row, max.row + 1)) yield SpatialKey(col, row))
      case _ => None
    }

    def extendSparse(current: SpacePartitioner[SpaceTimeKey], indices: Array[BigInt], toIndex: SpaceTimeKey => BigInt,
                     create: (Array[BigInt], Option[Array[SpaceTimeKey]]) => PartitionerIndex[SpaceTimeKey],
                     lk: Array[SpaceTimeKey], ts: Set[TemporalKey]): SpacePartitioner[SpaceTimeKey] = {
      val leftKeySet = lk.toSet
      rightKeys match {
        case Some(rk) =>
          val extra = for (k <- rk.distinct; t <- ts.toArray; key = SpaceTimeKey(k, t) if !leftKeySet.contains(key)) yield key
          if (extra.isEmpty) current
          else withIndex(create((indices ++ extra.map(toIndex)).distinct.sorted, Some(lk ++ extra)))
        case None =>
          keysWithinRightBounds(MAX_ENUMERATED_KEYS / math.max(ts.size, 1)) match {
            case Some(candidates) =>
              val extra = for (k <- candidates; t <- ts.iterator; key = SpaceTimeKey(k, t) if !leftKeySet.contains(key)) yield key
              if (!extra.hasNext) current // all keys within the bounds of right are keys of left, so are the keys of the result
              else {
                val extended = mutable.HashSet[BigInt]() ++= indices
                for (key <- extra) extended += toIndex(key)
                withIndex(create(extended.toArray.sorted, None))
              }
            case None => dense
          }
      }
    }

    leftPartitioner match {
      case Some(sp: SpacePartitioner[SpaceTimeKey @unchecked]) => (sp.index, leftKeys, timestamps) match {
        case (index: SparseSpaceTimePartitioner, Some(lk), Some(ts)) =>
          extendSparse(sp, index.indices, SparseSpaceTimePartitioner.toIndex(_, index.indexReduction),
            (indices, keys) => new SparseSpaceTimePartitioner(indices, index.indexReduction, keys), lk, ts)
        case (index: SparseSpaceOnlyPartitioner, Some(lk), Some(ts)) =>
          extendSparse(sp, index.indices, SparseSpaceOnlyPartitioner.toIndex(_, index.indexReduction),
            (indices, keys) => new SparseSpaceOnlyPartitioner(indices, index.indexReduction, keys), lk, ts)
        case (index: ByTileSpacetimePartitioner, _, _) if index.theKeys.isDefined =>
          rightKeys match {
            case Some(rk) =>
              val existingKeys = index.theKeys.get
              val extra = rk.distinct.filterNot(existingKeys.toSet)
              if (extra.isEmpty) sp else withIndex(new ByTileSpacetimePartitioner(Some(existingKeys ++ extra), index.indexReduction))
            case None => withIndex(new ByTileSpacetimePartitioner(indexReduction = index.indexReduction))
          }
        case (index @ (_: ByTileSpacetimePartitioner | _: ConfigurableSpaceTimePartitioner | SpaceTimeByMonthPartitioner), _, _) =>
          withIndex(index)
        case _ => dense
      }
      case _ => dense
    }
  }

  /**
   * Partitions `rdd` with `partitioner`, without a shuffle if its current partitioner assigns all keys to the same
   * partition ids. The shuffle is explicit because SpacePartitioner equality ignores the index.
   */
  private def alignPartitioning(rdd: RDD[(SpaceTimeKey, MultibandTile)], partitioner: SpacePartitioner[SpaceTimeKey]): RDD[(SpaceTimeKey, MultibandTile)] = {
    def sameKeyToRegion(a: PartitionerIndex[SpaceTimeKey], b: PartitionerIndex[SpaceTimeKey]): Boolean = (a, b) match {
      case _ if a eq b => true
      case (x: SparseSpaceTimePartitioner, y: SparseSpaceTimePartitioner) => x.indexReduction == y.indexReduction
      case (x: SparseSpaceOnlyPartitioner, y: SparseSpaceOnlyPartitioner) => x.indexReduction == y.indexReduction
      case (x: ByTileSpacetimePartitioner, y: ByTileSpacetimePartitioner) => x.indexReduction == y.indexReduction
      case _ => false
    }
    rdd.partitioner match {
      case Some(current) if current eq partitioner => rdd
      case Some(current: SpacePartitioner[SpaceTimeKey @unchecked])
        if sameKeyToRegion(current.index, partitioner.index) && current.regions.sameElements(partitioner.regions) =>
        new PartitionerOverrideRDD(rdd, partitioner)
      case _ => new ShuffledRDD[SpaceTimeKey, MultibandTile, MultibandTile](rdd, partitioner)
    }
  }

  def checkMetadataCompatible(left:TileLayerMetadata[_],right:TileLayerMetadata[_]): Unit = {
    if(!left.layout.equals(right.layout)) {
      throw new IllegalArgumentException(s"merge_cubes: Merging cubes with incompatible layout, please use resample_cube_spatial to align layouts. LayoutLeft: ${left.layout} Layout (right): ${right.layout}")
    }
    if(!left.crs.equals(right.crs)) {
      throw new IllegalArgumentException(s"merge_cubes: Merging cubes with incompatible CRS, please use resample_cube_spatial to align coordinate systems. LayoutLeft: ${left.crs} Layout (right): ${right.crs}")
    }
  }

  /**
   * Partitioner for a spatial cube that is resampled into the (merged) layout of a merge_cubes result.
   *
   * An existing partitioner is defined on the old key numbering. If the layout changes, its index is mapped to the target
   * layout: the keys of a sparse index are remapped with the same key mapping as the reprojection (negative keys, which
   * are filtered after resampling, are dropped), so the remapped keys are the keys that the resampled cube can have.
   * Other indices are rebuilt on the target bounds.
   */
  private def mergeTargetSpatialPartitioner(partitioner: Option[Partitioner], sourceMetadata: TileLayerMetadata[SpatialKey],
                                            targetCrs: CRS, targetLayout: LayoutDefinition, targetBounds: Bounds[SpatialKey]): Partitioner = {
    if (sourceMetadata.layout == targetLayout && sourceMetadata.crs == targetCrs) partitioner.orNull
    else partitioner match {
      case Some(sp: SpacePartitioner[SpatialKey @unchecked]) if targetBounds.nonEmpty =>
        val remap = org.openeo.geotrellis.reproject.TileRDDReproject.spatialKeyRemapper(sourceMetadata.layout, sourceMetadata.crs, targetLayout, targetCrs)
        org.openeo.geotrellis.reproject.TileRDDReproject.partitionerToTargetLayout(sp, remap, targetBounds)
      case _ if targetBounds.nonEmpty => SpacePartitioner[SpatialKey](targetBounds)
      case _ => null
    }
  }

  /**
   * Merges two spatial cubes. The metadata of the result covers the union of both cubes, the grid
   * (crs, cell size, tile size, grid origin) is determined by the left cube.
   */
  def mergeSpatialCubes(leftCube: MultibandTileLayerRDD[SpatialKey], rightCube: MultibandTileLayerRDD[SpatialKey], operator:String): ContextRDD[SpatialKey, MultibandTile, TileLayerMetadata[SpatialKey]] = {
    val mergedMd = GeneralUtils.mergedMetadata(leftCube.metadata, rightCube.metadata)
    // the partitioner of the left cube is defined on the old key numbering, map it to the merged layout if needed
    val targetPartitioner = mergeTargetSpatialPartitioner(leftCube.partitioner, leftCube.metadata, mergedMd.crs, mergedMd.layout, mergedMd.bounds)
    val resampledRight = resampleCubeSpatial_spatial(rightCube,mergedMd.crs,mergedMd.layout,NearestNeighbor,targetPartitioner)._2
    val resampledLeft = resampleCubeSpatial_spatial(leftCube,mergedMd.crs,mergedMd.layout,NearestNeighbor,targetPartitioner)._2
    checkMetadataCompatible(resampledLeft.metadata,resampledRight.metadata)
    val joined = outerJoin(resampledLeft,resampledRight)
    val updatedMetadata = mergedMd.copy(bounds = joined.metadata)
    mergeCubesGeneric(joined,operator,updatedMetadata,leftCube,rightCube)
  }

  /**
   * Merges two spacetime cubes. The metadata of the result covers the union of both cubes, the grid
   * (crs, cell size, tile size, grid origin) is determined by the left cube.
   */
  def mergeCubes(leftCube: MultibandTileLayerRDD[SpaceTimeKey], rightCube: MultibandTileLayerRDD[SpaceTimeKey], operator:String): ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]] = {
    // bounds are expressed in the key numbering of the merged layout, the target partitioner is built on these
    val mergedMd = GeneralUtils.mergedMetadata(leftCube.metadata, rightCube.metadata)
    val resampledRight = resampleCubeSpatial(rightCube,mergedMd, leftCube.partitioner,NearestNeighbor)._2
    val resampledLeft = resampleCubeSpatial(leftCube,mergedMd, leftCube.partitioner,NearestNeighbor)._2
    checkMetadataCompatible(resampledLeft.metadata, resampledRight.metadata)
    val joined = outerJoin(resampledLeft,resampledRight)
    val updatedMetadata = mergedMd.copy(bounds = joined.metadata)
    mergeCubesGeneric(joined,operator,updatedMetadata,leftCube,rightCube)
  }

  @org.openeo.geotrelliscommon.OpenEOProcess(id = "aspect", description = "Compute the aspect (orientation of steepest slope) for each pixel in a single-band DEM datacube.")
  def aspect(datacube: Object): Object = {
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        aspectGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        aspectGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
      case _ => throw new IllegalArgumentException(s"Unsupported rdd type for aspect: ${datacube}")
    }
  }

  def aspectGeneric[K: SpatialComponent: ClassTag](datacube:MultibandTileLayerRDD[K]): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]] = {
    datacube.sparkContext.setCallSite(s"aspect")
    datacube.aspect()
  }

  def slope(datacube: Object): Object = {
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        slopeGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        slopeGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
      case _ => throw new IllegalArgumentException(s"Unsupported rdd type for slope: ${datacube}")
    }
  }

  def slopeGeneric[K: SpatialComponent: ClassTag](datacube:MultibandTileLayerRDD[K]): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]] = {
    datacube.sparkContext.setCallSite(s"slope")
    datacube.slope()
  }

  def corsaCompress(datacube: MultibandTileLayerRDD[_]): AnyRef =
    datacube.metadata.bounds.get.maxKey match {
      case _: SpatialKey => corsaCompressGeneric(datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case _: SpaceTimeKey => corsaCompressGeneric(datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
    }

  def corsaCompressGeneric[K: SpatialComponent: ClassTag, M: Component[*, Bounds[K]]](datacube: MultibandTileLayerRDD[K]): MultibandTileLayerRDD[K] = {
    val expectedTileSize = 120

    val retiled =
      if (datacube.metadata.tileCols == expectedTileSize && datacube.metadata.tileRows == expectedTileSize) datacube
      else retileGeneric(datacube, sizeX = expectedTileSize, sizeY = expectedTileSize, overlapX = 0, overlapY = 0)

    val newTileLayout = retiled.metadata.tileLayout.copy(tileCols = 60, tileRows = 60)
    val newBounds = retiled.metadata.getComponent[Bounds[K]].flatMap { keyBounds =>
      keyBounds.rekey(retiled.metadata.layout, retiled.metadata.layout.copy(tileLayout = newTileLayout))
    }

    val modelDir = corsa.modelDir

    ContextRDD(
      retiled.mapValues(tile => corsa.compress(modelDir, tile)),
      retiled.metadata.copy(layout = retiled.metadata.layout.copy(tileLayout = newTileLayout), bounds = newBounds)
    )
  }

  def corsaDecompress(datacube: MultibandTileLayerRDD[_]): AnyRef =
    datacube.metadata.bounds.get.maxKey match {
      case _: SpatialKey => corsaDecompressGeneric(datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case _: SpaceTimeKey => corsaDecompressGeneric(datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
    }

  def corsaDecompressGeneric[K: SpatialComponent: ClassTag, M: Component[*, Bounds[K]]](datacube: MultibandTileLayerRDD[K]): MultibandTileLayerRDD[K] = {
    val expectedTileSize = 60

    val retiled =
      if (datacube.metadata.tileCols == expectedTileSize && datacube.metadata.tileRows == expectedTileSize) datacube
      else retileGeneric(datacube, sizeX = expectedTileSize, sizeY = expectedTileSize, overlapX = 0, overlapY = 0)

    val newTileLayout = retiled.metadata.tileLayout.copy(tileCols = 120, tileRows = 120)
    val newBounds = retiled.metadata.bounds.flatMap { keyBounds =>
      keyBounds.rekey(retiled.metadata.layout, retiled.metadata.layout.copy(tileLayout = newTileLayout))
    }

    val modelDir = corsa.modelDir

    ContextRDD(
      retiled.mapValues(tile => corsa.decompress(modelDir, tile)),
      retiled.metadata.copy(layout = retiled.metadata.layout.copy(tileLayout = newTileLayout), bounds = newBounds)
    )
  }

  //noinspection ScalaUnusedSymbol
  def corsaCompressV2(datacube: MultibandTileLayerRDD[_], modelTileSize: Int): AnyRef =
    datacube.metadata.bounds.get.maxKey match {
      case _: SpatialKey => corsaCompressV2Generic(datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], modelTileSize)
      case _: SpaceTimeKey => corsaCompressV2Generic(datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], modelTileSize)
    }

  def corsaCompressV2Generic[K: SpatialComponent: ClassTag, M: Component[*, Bounds[K]]](datacube: MultibandTileLayerRDD[K], modelTileSize: Int): MultibandTileLayerRDD[K] = {
    val expectedTileSize = modelTileSize

    val retiled =
      if (datacube.metadata.tileCols == expectedTileSize && datacube.metadata.tileRows == expectedTileSize) datacube
      else retileGeneric(datacube, sizeX = expectedTileSize, sizeY = expectedTileSize, overlapX = 0, overlapY = 0)

    val newTileLayout = retiled.metadata.tileLayout.copy(tileCols = expectedTileSize / 2, tileRows = expectedTileSize / 2)
    val newBounds = retiled.metadata.getComponent[Bounds[K]].flatMap { keyBounds =>
      keyBounds.rekey(retiled.metadata.layout, retiled.metadata.layout.copy(tileLayout = newTileLayout))
    }

    ContextRDD(
      retiled.mapValues(corsa.compressV2),
      retiled.metadata.copy(layout = retiled.metadata.layout.copy(tileLayout = newTileLayout), bounds = newBounds)
    )
  }

  //noinspection ScalaUnusedSymbol
  def corsaDecompressV2(datacube: MultibandTileLayerRDD[_], modelTileSize: Int): AnyRef =
    datacube.metadata.bounds.get.maxKey match {
      case _: SpatialKey => corsaDecompressV2Generic(datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], modelTileSize)
      case _: SpaceTimeKey => corsaDecompressV2Generic(datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], modelTileSize)
    }

  def corsaDecompressV2Generic[K: SpatialComponent: ClassTag, M: Component[*, Bounds[K]]](datacube: MultibandTileLayerRDD[K], modelTileSize: Int): MultibandTileLayerRDD[K] = {
    val expectedTileSize = modelTileSize / 2

    val retiled =
      if (datacube.metadata.tileCols == expectedTileSize && datacube.metadata.tileRows == expectedTileSize) datacube
      else retileGeneric(datacube, sizeX = expectedTileSize, sizeY = expectedTileSize, overlapX = 0, overlapY = 0)

    val newTileLayout = retiled.metadata.tileLayout.copy(tileCols = modelTileSize, tileRows = modelTileSize)
    val newBounds = retiled.metadata.bounds.flatMap { keyBounds =>
      keyBounds.rekey(retiled.metadata.layout, retiled.metadata.layout.copy(tileLayout = newTileLayout))
    }

    ContextRDD(
      retiled.mapValues(corsa.decompressV2),
      retiled.metadata.copy(layout = retiled.metadata.layout.copy(tileLayout = newTileLayout), bounds = newBounds)
    )
  }

  def convertDataType(datacube: Object, dataType: String): Object = {
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        convertDataTypeGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], dataType)
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        convertDataTypeGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], dataType)
      case _ => throw new IllegalArgumentException(s"Unsupported rdd type for convert_data_type: ${datacube}")
    }
  }

  private[geotrellis] def convertDataTypeGeneric[K: SpatialComponent: ClassTag](datacube:MultibandTileLayerRDD[K], dataType: String): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]] = {
    datacube.sparkContext.setCallSite(s"convert_data_type")
    val targetCellType = try {
      CellType.fromName(dataType)
    } catch {
      case _: IllegalArgumentException => throw new IllegalArgumentException(s"Data type $dataType is not supported")
    }
    datacube.convert(targetCellType)
  }


  private def mergeCubesGeneric[K: ClassTag
  ](joined: RDD[(K, (Option[MultibandTile], Option[MultibandTile]))], operator: String, metadata: TileLayerMetadata[K], leftCube: MultibandTileLayerRDD[_], rightCube: MultibandTileLayerRDD[_]): ContextRDD[K, MultibandTile, TileLayerMetadata[K]] = {
    def convert(tile: MultibandTile): MultibandTile =
      if (tile.bandCount == 0) tile else tile.mapBands((_, t) => safeConvert(t, metadata.cellType))
    val converted = joined.mapValues { case (l, r) => (l.map(convert), r.map(convert)) }
    if (operator == null) {
      combine_bands(converted, leftCube, rightCube, metadata)
    } else {
      resolve_merge_overlap(converted, operator, metadata)
    }
  }


  /**
   * Band counts of the two cubes of a merge_cubes, the cubes can have different key types.
   */
  private def combine_bands[K](joined: RDD[(K, (Option[MultibandTile], Option[MultibandTile]))], leftCube: MultibandTileLayerRDD[_], rightCube: MultibandTileLayerRDD[_], updatedMetadata: TileLayerMetadata[K])(implicit kt: ClassTag[K], ord: Ordering[K] = null) = {
    leftCube.sparkContext.setJobDescription(s"Merge cubes: get bandcount ${leftCube.name}")
    val leftBandCount = RDDBandCount(leftCube)
    leftCube.sparkContext.setJobDescription(s"Merge cubes: get bandcount ${rightCube.name}")
    val rightBandCount = RDDBandCount(rightCube)
    leftCube.sparkContext.clearJobGroup()
    // Concatenation band counts are allowed to differ, but all resulting multiband tiles should have the same count
    new ContextRDD(joined.mapValues({
      case (None, Some(r)) => MultibandTile(Vector.fill(leftBandCount)(ArrayTile.empty(r.cellType, r.cols, r.rows)) ++ r.bands)
      case (Some(l), None) => MultibandTile(l.bands ++ Vector.fill(rightBandCount)(ArrayTile.empty(l.cellType, l.cols, l.rows)))
      case (Some(l), Some(r)) => {
        if (l.bandCount != leftBandCount || r.bandCount != rightBandCount) {
          throw new IllegalArgumentException(s"The number of bands in the metadata ${leftBandCount}/${rightBandCount} does not match the actual band count in the cubes (left/right): ${l.bandCount}/${r.bandCount}. You can fix this by explicitly specifying correct band labels.")
        } else {
          MultibandTile(l.bands ++ r.bands)
        }
      }
      case (None, None) => throw new IllegalStateException("Unexpected empty pair in merge_cubes")
    }), updatedMetadata)
  }

  private def resolve_merge_overlap[K](joinedRDD: RDD[(K, (Option[MultibandTile], Option[MultibandTile]))], operator: String, updatedMetadata: TileLayerMetadata[K])(implicit kt: ClassTag[K], ord: Ordering[K] = null) = {
    // Pairwise merging of bands, evaluated with the OpenEOProcessScriptBuilder so that the overlap resolver
    // behaves exactly the same as the same process in other callbacks (nodata handling, data types).
    val overlapResolver = operatorToScriptBuilder(operator)
    def binaryOp(left: Tile, right: Tile): Tile =
      overlapResolver.generateFunction(Map("x" -> Seq(left), "y" -> Seq(right)))(Seq(left, right)).head

    // The resolver can change the cell type (e.g. divide on integers gives floats), so the output cell type is
    // determined by evaluating it on a 1x1 tile, combined with the input cell type for the non-overlapping tiles.
    // This relies on the output cell type of the supported operators only depending on the input cell types, not on
    // the pixel values. OpenEOProcessScriptBuilder.getOutputCellType can't be used instead: it only knows the input
    // types of the default "data" parameter, not of "x" and "y", and would fall back to float32.
    val probe = ArrayTile.empty(updatedMetadata.cellType, 1, 1)
    val outputCellType = cellTypeUnionWithNoData(updatedMetadata.cellType, binaryOp(probe, probe).cellType)

    def toOutputCellType(tile: MultibandTile): MultibandTile =
      if (tile.cellType == outputCellType) tile else tile.mapBands((_, t) => safeConvert(t, outputCellType))

    new ContextRDD(joinedRDD.mapValues({ case (l, r) =>
      if (r.isEmpty || r.get.bandCount==0) toOutputCellType(l.get)
      else if (l.isEmpty || l.get.bandCount==0) toOutputCellType(r.get)
      else {
        if (l.get.bandCount != r.get.bandCount) {
          throw new IllegalArgumentException("Merging cubes with an overlap resolver is only supported when band counts are the same. I got: %d and %d".format(l.get.bandCount, r.get.bandCount))
        }
        MultibandTile(l.get.bands.zip(r.get.bands).map { case (left, right) => safeConvert(binaryOp(left, right), outputCellType) })
      }
    }), updatedMetadata.copy(cellType = outputCellType))
  }

  /**
   * Builds the overlap resolver of merge_cubes with the [[OpenEOProcessScriptBuilder]], as `operator(x, y)` or
   * `operator(data = [x, y])` depending on the signature of the process. `x` is the left cube, `y` the right cube.
   */
  private def operatorToScriptBuilder(operator: String): OpenEOProcessScriptBuilder = {
    val xyOperators = Set("add", "subtract", "multiply", "divide", "and", "or", "xor")
    val dataOperators = Set("sum", "product", "max", "min", "mean")
    val builder = new OpenEOProcessScriptBuilder
    val xParam: Object = Map("from_parameter" -> "x").asJava
    val yParam: Object = Map("from_parameter" -> "y").asJava
    if (xyOperators.contains(operator)) {
      val args = Map[String, Object]("x" -> xParam, "y" -> yParam).asJava
      builder.expressionStart(operator, args)
      builder.argumentStart("x")
      builder.fromParameter("x")
      builder.argumentEnd()
      builder.argumentStart("y")
      builder.fromParameter("y")
      builder.argumentEnd()
      builder.expressionEnd(operator, args)
    } else if (dataOperators.contains(operator)) {
      val args = Map[String, Object]("data" -> Seq(xParam, yParam).asJava).asJava
      builder.expressionStart(operator, args)
      builder.arrayStart("data")
      builder.fromParameter("x")
      builder.arrayElementDone()
      builder.fromParameter("y")
      builder.arrayElementDone()
      builder.arrayEnd()
      builder.expressionEnd(operator, args)
    } else {
      throw new UnsupportedOperationException("The operator: %s is not supported when merging cubes. Supported operators are: %s".format(operator, (xyOperators ++ dataOperators).mkString(", ")))
    }
    builder
  }

  def remove_overlap(datacube: MultibandTileLayerRDD[SpaceTimeKey], sizeX:Int, sizeY:Int, overlapX:Int, overlapY:Int): MultibandTileLayerRDD[SpaceTimeKey] = {
    datacube.withContext(_.mapValues(_.crop(overlapX,overlapY,overlapX+sizeX-1,overlapY+sizeY-1,Options(clamp=false)).mapBands{ (index,tile) => tile.toArrayTile()}))
  }


  private def computeRegridPartitioner[K: SpatialComponent: ClassTag](
      datacube: MultibandTileLayerRDD[K], targetCols: Int, targetRows: Int,
      overlapX: Int = 0, overlapY: Int = 0): Option[Partitioner] = {
    val md = datacube.metadata
    val ld = md.getComponent[LayoutDefinition]
    val oldW = ld.tileLayout.tileCols
    val oldH = ld.tileLayout.tileRows

    val newBounds = RegridFixed.computeNewBounds(md.bounds, oldW, oldH, targetCols, targetRows)
    // Use the full buffered tile size (including overlap) for memory estimation
    computePartitionerForBounds(datacube, newBounds, targetCols + 2 * overlapX, targetRows + 2 * overlapY)
  }

  /**
   * Creates a SpacePartitioner for the given target key bounds, with an index reduction based on the
   * (target) tile size, cell type and band count of the datacube.
   */
  private[geotrellis] def computePartitionerForBounds[K: SpatialComponent: ClassTag](
      datacube: MultibandTileLayerRDD[K], newBounds: Bounds[K], tileCols: Int, tileRows: Int): Option[Partitioner] = {
    val bandCount = DatacubeSupport.maybeBandLabels(datacube).map(_.size).getOrElse(DEFAULT_BAND_COUNT)
    val indexReduction = DatacubeSupport.computeReductionForTileSize(
      tileCols, tileRows, datacube.metadata.cellType.bits, bandCount)

    newBounds match {
      case KeyBounds(newMinKey, newMaxKey) =>
        implicitly[ClassTag[K]].runtimeClass match {
          case c if c == classOf[SpaceTimeKey] =>
            val stBounds = KeyBounds(newMinKey.asInstanceOf[SpaceTimeKey], newMaxKey.asInstanceOf[SpaceTimeKey])
            val index = new ConfigurableSpaceTimePartitioner(indexReduction)
            logger.debug(f"RegridFixed: using SpaceTimeKey partitioner with indexReduction=$indexReduction")
            Some(SpacePartitioner[SpaceTimeKey](stBounds)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), index))
          case _ =>
            val spatialBounds = KeyBounds(newMinKey.asInstanceOf[SpatialKey], newMaxKey.asInstanceOf[SpatialKey])
            val index = new ConfigurableSpatialPartitionerReduceZ(indexReduction)
            logger.debug(f"RegridFixed: using SpatialKey partitioner with indexReduction=$indexReduction")
            Some(SpacePartitioner[SpatialKey](spatialBounds)(implicitly, implicitly, index))
        }
      case EmptyBounds => None
    }
  }

  def retile(datacube: Object, sizeX:Int, sizeY:Int, overlapX:Int, overlapY:Int): Object = {

    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        retileGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], sizeX, sizeY, overlapX, overlapY)
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        retileGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], sizeX, sizeY, overlapX, overlapY)
      case _ => throw new IllegalArgumentException(s"Unsupported rdd type to retile: ${datacube}")
    }
  }
  def retileGeneric[K: SpatialComponent: ClassTag
  ](datacube: MultibandTileLayerRDD[K], sizeX:Int, sizeY:Int, overlapX:Int, overlapY:Int): MultibandTileLayerRDD[K] = {
    val regridded =
    if(sizeX >0 && sizeY > 0){
      val filteredCube = filterNegativeSpatialKeys(datacube)
      val partitioner = computeRegridPartitioner(filteredCube, sizeX, sizeY, overlapX, overlapY)
      RegridFixed(filteredCube, sizeX, sizeY, partitioner)
    }else{
      datacube
    }
    if(overlapX >0 && overlapY > 0) {
      regridded.withContext(_.bufferTiles(_ => BufferSizes(overlapX,overlapX,overlapY,overlapY)).mapValues(tile=>{
        makeSquareTile(tile, sizeX, sizeY, overlapX, overlapY)
      }))
    }else{
      regridded
    }

  }


  def makeSquareTile(tile: BufferedTile[MultibandTile], sizeX: Int, sizeY: Int, overlapX: Int, overlapY: Int) = {
    val result = tile.tile

    val fullSizeX = sizeX + 2 * overlapX
    val fullSizeY = sizeY + 2 * overlapY
    if (result.cols == fullSizeX && result.rows == fullSizeY) {
      result
    }
    else if (tile.targetArea.colMin < overlapX && tile.targetArea.rowMin < overlapY) {
      result.mapBands { (index, t) => PaddedTile(t, overlapX, overlapY, fullSizeX, fullSizeY) }
    } else if (tile.targetArea.colMin < overlapX) {
      result.mapBands { (index, t) => PaddedTile(t, overlapX, 0, fullSizeX, fullSizeY) }
    } else if (tile.targetArea.rowMin < overlapY) {
      result.mapBands { (index, t) => PaddedTile(t, 0, overlapY, fullSizeX, fullSizeY) }
    } else {
      result.mapBands { (index, t) => PaddedTile(t, 0, 0, fullSizeX, fullSizeY) }
    }
  }

  /**
   * Joins a SpaceTimeKey-indexed cube (left) with a SpatialKey-indexed cube (right).
   *
   * @param leftOuterJoin when true, every spacetime key of `left` is preserved in the result,
   *                       even when `right` has no matching spatial key (paired with `None`).
   *                       When false, only spacetime keys with a matching spatial key on `right`
   *                       are kept (plain inner join).
   */
  def leftJoinSpacetimeSpatial[T : ClassTag](left: MultibandTileLayerRDD[SpaceTimeKey], right: RDD[(SpatialKey, T)], leftOuterJoin: Boolean): RDD[(SpaceTimeKey, (MultibandTile, Option[T]))] = {
    val maybePartitioner = left.partitioner.collect {
      case partitioner: SpacePartitioner[_] => partitioner.asInstanceOf[SpacePartitioner[SpaceTimeKey]]
    }
    val maybeIndex = maybePartitioner.map(_.index)

    if (maybeIndex.exists(_.isInstanceOf[ByTileSpacetimePartitioner])) {
      val byTileIndex = maybeIndex.get.asInstanceOf[ByTileSpacetimePartitioner]
      // The right (spatial) cube needs to be replicated over every distinct temporal key that
      // occurs in the left cube, otherwise only the (arbitrary) single temporal key we'd pick
      // would end up joined and all other dates would be silently dropped.
      val timestamps = left.map(_._1.temporalKey).distinct().collect().toSet
      val rightAsSpacetime = right
        .flatMap { case (spatialKey, tile) =>
          timestamps.map { temporalKey => (SpaceTimeKey(spatialKey.col, spatialKey.row, temporalKey), tile) }
        }
        .partitionBy(SpacePartitioner[SpaceTimeKey](left.metadata.bounds.get)(SpaceTimeKey.Boundable, ClassTag(classOf[SpaceTimeKey]), byTileIndex))
      if (leftOuterJoin) {
        left.leftOuterJoin(rightAsSpacetime, maybePartitioner.get)
      } else {
        left.join(rightAsSpacetime, maybePartitioner.get).mapValues { case (l, r) => (l, Some(r)) }
      }
    } else {
      val maybeKeys = findPartitionerKeys(left)
      logger.info(s"leftJoinSpacetimeSpatial: Found ${maybeKeys.map(_.size).getOrElse(0)} keys in left cube for partitioner ${maybePartitioner.getOrElse("None")}")
      maybeKeys match {
        case Some(partitionerKeys) =>
          val timestamps = partitionerKeys.map(_.temporalKey).toSet
          val rightAsSpacetime = right
            .flatMap { case (spatialKey, tile) =>
              timestamps.map { temporalKey =>
                (SpaceTimeKey(spatialKey.col, spatialKey.row, temporalKey), tile)
              }
            }
          val rightWithMetadata: RDD[(SpaceTimeKey, T)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = ContextRDD(rightAsSpacetime, left.metadata)
          if (leftOuterJoin) {
            left.leftOuterJoin(maybePartitioner.get(rightWithMetadata), left.partitioner.get)
          } else {
            left.join(maybePartitioner.get(rightWithMetadata), maybePartitioner.get).mapValues { case (l, r) => (l, Some(r)) }
          }
        case None =>
          new SpatialToSpacetimeJoinRdd[T](left, right, leftOuterJoin)
      }
    }
  }

  def rasterMask_spacetime_spatial(datacube: MultibandTileLayerRDD[SpaceTimeKey], mask: MultibandTileLayerRDD[SpatialKey], replacement: java.lang.Double): MultibandTileLayerRDD[SpaceTimeKey] = {
    val resampledMask = resampleCubeSpatial_spatial(mask, datacube.metadata.crs, datacube.metadata.layout, ResampleMethods.NearestNeighbor, null)._2
    // Every spacetime key of the datacube must be preserved: a spatial key missing from the
    // (possibly sparse) mask cube means there is no mask information for that key, so the data
    // should be passed through unmodified rather than dropped.
    val joined = leftJoinSpacetimeSpatial(datacube, resampledMask, leftOuterJoin = true)

    val replacementInt: Int = if (replacement == null) NODATA else replacement.intValue()
    val replacementDouble: Double = if (replacement == null) doubleNODATA else replacement
    val masked = joined.mapValues(t => {
      val dataTile = t._1

      t._2 match {
        case Some(maskTile) =>
          var maskIndex = 0
          dataTile.mapBands((index, tile) => {
            if (dataTile.bandCount == maskTile.bandCount) {
              maskIndex = index
            }
            tile.dualCombine(maskTile.band(maskIndex))((v1, v2) => if (v2 != 0 && isData(v1)) replacementInt else v1)((v1, v2) => if (v2 != 0.0 && isData(v1)) replacementDouble else v1)
          })
        case None =>
          // No mask information for this spacetime key: leave the data unmodified.
          dataTile
      }

    })

    new ContextRDD(masked, datacube.metadata).convert(datacube.metadata.cellType)
  }

  def rasterMask(datacube: MultibandTileLayerRDD[SpaceTimeKey], mask: MultibandTileLayerRDD[SpaceTimeKey], replacement: java.lang.Double): MultibandTileLayerRDD[SpaceTimeKey] = {
    val resampledMask = resampleCubeSpatial_spacetime(mask, datacube.metadata.crs, datacube.metadata.layout, ResampleMethods.NearestNeighbor, datacube.partitioner.orNull)._2
    rasterMaskGeneric(datacube,resampledMask,replacement).convert(datacube.metadata.cellType)
  }

  def rasterMask_spatial_spatial(datacube: MultibandTileLayerRDD[SpatialKey], mask: MultibandTileLayerRDD[SpatialKey], replacement: java.lang.Double): MultibandTileLayerRDD[SpatialKey] = {
    val resampledMask = resampleCubeSpatial_spatial(mask, datacube.metadata.crs, datacube.metadata.layout, ResampleMethods.NearestNeighbor, datacube.partitioner.orNull)._2
    rasterMaskGeneric(datacube,resampledMask,replacement).convert(datacube.metadata.cellType)
  }

  def rasterMaskGeneric[K: Boundable: PartitionerIndex: ClassTag,M: GetComponent[*, Bounds[K]]]
  (datacube: RDD[(K,MultibandTile)] with Metadata[M], mask: RDD[(K,MultibandTile)] with Metadata[M], replacement: java.lang.Double): RDD[(K,MultibandTile)] with Metadata[M] = {
    datacube.sparkContext.setCallSite("mask with rastercube")
    DatacubeSupport.rasterMaskGeneric(datacube, mask, replacement)
  }

  /**
    * Implementation of openeo apply_kernel
    * https://open-eo.github.io/openeo-api/v/0.4.2/processreference/#apply_kernel
    * celltype is automatically converted to an appropriate celltype, depending on the kernel.
    *
    *
    * @param datacube
    * @param kernel The kernel to be applied on the data cube. The kernel has to be as many dimensions as the data cube has dimensions.
    *
    *               This is basically a shortcut for explicitly multiplying each value by a factor afterwards, which is often required for some kernel-based algorithms such as the Gaussian blur.
    * @tparam K
    * @return
    */
  def apply_kernel[K: SpatialComponent: ClassTag](datacube:MultibandTileLayerRDD[K],kernel:Tile): RDD[(K, MultibandTile)] with Metadata[TileLayerMetadata[K]] = {
    datacube.sparkContext.setCallSite(s"apply_kernel")
    val k = new Kernel(kernel)
    val outputCellType = datacube.convert(cellTypeUnionWithNoData(datacube.metadata.cellType, kernel.cellType))
    MultibandFocalOperation(outputCellType, k, None) { (tile, bounds: Option[GridBounds[Int]]) =>
      OpenEOProcesses.convolveTile(tile, kernel, bounds)
    }
  }

  /**
    * Apply kernel for spacetime data cubes.
    * @see #apply_kernel
    *
    */
  def apply_kernel_spacetime(datacube:MultibandTileLayerRDD[SpaceTimeKey],kernel:Tile): RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = {
    return apply_kernel(datacube,kernel)
  }

  /**
    * Apply kernel for spatial data cubes.
    * @see #apply_kernel
    */
  def apply_kernel_spatial(datacube:MultibandTileLayerRDD[SpatialKey], kernel:Tile): RDD[(SpatialKey, MultibandTile)] with Metadata[TileLayerMetadata[SpatialKey]] = {
    return apply_kernel(datacube,kernel)
  }

  def write_geotiffs(datacube:MultibandTileLayerRDD[SpatialKey],location: String, zoom:Int) = {
    Filesystem.ensureDirectory(new File(location).getAbsolutePath)
    //val currentLayout = datacube.metadata.layout.tileLayout
    //datacube.tileToLayout(datacube.metadata.copy(layout =  datacube.metadata.layout.copy(tileLayout = TileLayout() )))
    datacube.toGeoTiffs(Tags.empty,GeoTiffOptions(DeflateCompression)).foreach(t=>{
      val path = location + "/tile" + t._1.col.toString + "_" + t._1.row.toString + ".tiff"
      t._2.write(path,true)
    })
  }

  def crop_spatial(datacube:MultibandTileLayerRDD[SpatialKey], bounds:Extent):MultibandTileLayerRDD[SpatialKey]={
    datacube.crop(bounds,Options(force=false,clamp=true))
  }

  def crop_spacetime(datacube:MultibandTileLayerRDD[SpaceTimeKey], bounds:Extent):MultibandTileLayerRDD[SpaceTimeKey]={
    datacube.crop(bounds,Options(force=false,clamp=true))
  }

  def crop(datacube:Object, bounds:Extent):Object ={
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        crop_spatial(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]],bounds)
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]  =>
        crop_spacetime(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]],bounds)
      case _ => throw new IllegalArgumentException("Unsupported rdd type to crop: ${rdd}")
    }

  }


  def crop_metadata_generic[K: SpatialComponent: ClassTag](datacube:MultibandTileLayerRDD[K],bounds:Extent):MultibandTileLayerRDD[K] = {
    //taking intersection avoids that we enlarge the extent, and go out of reach for current partitioner, also makes sense that multiple spatial filters take intersection
    val intersection = datacube.metadata.extent.intersection(bounds).getOrElse {
      logger.warn("Intersection between the current extent and extent provided by spatial filtering operation is empty!")
      bounds
    }

    val newBounds = datacube.metadata.extentToBounds(intersection)
    val updatedMetadata = datacube.metadata.copy(extent = intersection, bounds = datacube.metadata.bounds.get.setSpatialBounds(newBounds))
    ContextRDD(datacube.rdd.filter(t=>{
      val key: SpatialKey = t._1.getComponent[SpatialKey]
      newBounds.contains(key.col,key.row)
    }),updatedMetadata)
  }

  /**
   * Crop a datacube by only cropping metadata and filtering keys that are out of range.
   * This is a less expensive operation than actually cropping all tiles, or regridding, which can be applied by the output format if needed..
   *
   * @param datacube
   * @param bounds
   * @return
   */
  def crop_metadata(datacube:Object, bounds:Extent):Object ={
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        crop_metadata_generic(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]],bounds)
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]  =>
        crop_metadata_generic(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]],bounds)
      case _ => throw new IllegalArgumentException("Unsupported rdd type to crop: ${rdd}")
    }

  }

  def relabel_temporal(datacube: Object, sourceLabels: util.ArrayList[String], targetLabels: util.ArrayList[String]): Object = {
    datacube match {
      case rdd if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]  =>
        relabel_temporal_generic(rdd.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], sourceLabels.asScala.toList, targetLabels.asScala.toList)
      case _ => throw new IllegalArgumentException("Unsupported rdd type to relabel along time dimension: ${rdd}")
    }
  }

  def relabel_temporal_generic(datacube: MultibandTileLayerRDD[SpaceTimeKey], sourceLabels: List[String], targetLabels: List[String]): MultibandTileLayerRDD[SpaceTimeKey] = {
    val sourceInstants = sourceLabels.map(l => ZonedDateTime.parse(l).toInstant.toEpochMilli)
    val targetInstants = targetLabels.map(l => ZonedDateTime.parse(l).toInstant.toEpochMilli)

    // Preserve indexOf's first-match behaviour for duplicate source labels.
    val indices = sourceInstants.zipWithIndex.reverseIterator.toMap
    val targets = targetInstants.toVector
    val resultRDD = datacube.map { case (key, tile) =>
      val updated = indices.get(key.instant) match {
        case Some(i) => SpaceTimeKey(key.spatialKey, TemporalKey(targets(i)))
        case None => key
      }
      (updated, tile)
    }
    val (first, last) = resultRDD.keys.map(key => (key.instant, key.instant)).reduce {
      case ((a, b), (c, d)) => (math.min(a, c), math.max(b, d))
    }

    val minKey = SpaceTimeKey(datacube.metadata.bounds.get.minKey.spatialKey, TemporalKey(first))
    val maxKey = SpaceTimeKey(datacube.metadata.bounds.get.maxKey.spatialKey, TemporalKey(last))
    val newMetadata = datacube.metadata.copy(bounds = Bounds[SpaceTimeKey](minKey, maxKey))
    ContextRDD(resultRDD, newMetadata)
  }

  // Real overload, not a default parameter: Py4J callers must supply every argument, so a default
  // value alone wouldn't keep them on the legacy path.
  def toSclDilationMask(datacube: MultibandTileLayerRDD[SpaceTimeKey], erosionKernelSize: Int, mask1Values: util.List[Int], mask2Values: util.List[Int], kernel1Size: Int, kernel2Size: Int): MultibandTileLayerRDD[SpaceTimeKey] =
    toSclDilationMask(datacube, erosionKernelSize, mask1Values, mask2Values, kernel1Size, kernel2Size, useSeparableConvolution = true)

  /**
   * @param useSeparableConvolution use the faster separable convolution instead of the original
   *                                 FFT-based dilation. Not bit-identical on real data (rare
   *                                 boundary-pixel flips near the mask thresholds).
   */
  def toSclDilationMask(datacube: MultibandTileLayerRDD[SpaceTimeKey], erosionKernelSize: Int, mask1Values: util.List[Int], mask2Values: util.List[Int], kernel1Size: Int, kernel2Size: Int, useSeparableConvolution: Boolean): MultibandTileLayerRDD[SpaceTimeKey] = {
    val filter: SCLMaskFilter =
      if (useSeparableConvolution) new SCLConvolutionFilter(erosionKernelSize, mask1Values, mask2Values, kernel1Size, kernel2Size)
      else new LegacySCLConvolutionFilter(erosionKernelSize, mask1Values, mask2Values, kernel1Size, kernel2Size)
    // Buffer each input tile so that the dilation is consistent across tile boundaries.
    val bufferInPixels: Int = filter.bufferInPixels
    val bufferedRDD: RDD[(SpaceTimeKey, BufferedTile[MultibandTile])] = datacube.bufferTiles(bufferInPixels, spacePartitionerIfUnpartitioned(datacube))
    // Create mask.
    val mask: RDD[(SpaceTimeKey, MultibandTile)] = bufferedRDD.mapValues((tile: BufferedTile[MultibandTile]) => {
      MultibandTile(filter.createMask(tile.tile, tile.targetArea))
    })
    val updatedMetadata = datacube.metadata.copy(cellType = BitCellType)
    ContextRDD(new ShuffledRDD[SpaceTimeKey, MultibandTile,MultibandTile](mask,mask.partitioner.get), updatedMetadata)
  }

  def mergeTiles(tiles: MultibandTileLayerRDD[SpaceTimeKey]): MultibandTileLayerRDD[SpaceTimeKey] = {
    // groupByKey() would give an unpartitioned cube a HashPartitioner
    val partitioner: Partitioner = tiles.partitioner.getOrElse {
      if (tiles.metadata.bounds.nonEmpty) SpacePartitioner(tiles.metadata.bounds) else new HashPartitioner(tiles.getNumPartitions)
    }
    ContextRDD(tiles.groupByKey(partitioner).mapValues { iter => iter.reduce { _ merge _ } }, tiles.metadata)
  }

  def cubeStatistics(cube: Object): util.Map[String,Any] = {
    cube match {
      case rdd1 if cube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        cubeStatisticsGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]])
      case rdd2 if cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        cubeStatisticsGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]])
      case _ => throw new IllegalArgumentException(s"Unsupported cube type for statistics: ${cube}")
    }
  }

  def cubeStatisticsGeneric[K: SpatialComponent: ClassTag](cube: MultibandTileLayerRDD[K]): util.Map[String,Any] = {
    val bandCount = maybeBandCount(cube).getOrElse(-1)
    val keyCount: Int =
    if(cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]) {
      findPartitionerKeys(cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]]).map(_.length).getOrElse(-1)
    }else{
      findPartitionerSpatialKeys(cube).map(_.length).getOrElse(-1)
    }
    val estimatedSize =
      if(keyCount >=0 && bandCount >=0)
        cube.metadata.cellType.bits * cube.metadata.layout.tileLayout.tileSize * keyCount * bandCount / (8*1024*1024)
      else -1

    Map(
      "partition_count" -> cube.partitions.length,
      "partitioner_index" -> maybePartitionerIndex(cube),
      "key_count" -> keyCount,
      "spatial_key_count" -> findPartitionerSpatialKeys(cube).map(_.length).getOrElse(-1),
      "band_count" -> bandCount,
      "size_estimate_mb" -> estimatedSize
    ).asJava
  }

  def predictONNX(datacube: Object, model: String): Object = {
    datacube match {
      case rdd1 if datacube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        if (model.endsWith(".onnx")) onnx.predictONNXModel(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], model)
        else if (model.startsWith("{")) onnx.predictONNXSTAC(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], model)
        else if (model.contains("json")) onnx.predictONNXSTACFile(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], model)
        else throw new IllegalArgumentException(s"ONNX: Only supports models with .onnx extension, but got $model.")
      case rdd2 if datacube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        if (model.endsWith(".onnx")) onnx.predictONNXModel(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], model)
        else if (model.startsWith("{")) onnx.predictONNXSTAC(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], model)
        else if (model.contains(".json")) onnx.predictONNXSTACFile(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], model)
        else throw new IllegalArgumentException(s"ONNX: Only supports models with .onnx extension, but got $model.")
      case _ => throw new IllegalArgumentException(s"Unsupported rdd type for predict_onnx: $datacube")
    }
  }


  def checkPoint(cube: Object): Unit = {
    cube match {
      case rdd1 if cube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].checkpoint()
      case rdd2 if cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].checkpoint()
      case _ => throw new IllegalArgumentException(s"Unsupported cube type for checkpoint: ${cube}")
    }
  }

  def localCheckpoint(cube: Object): Object = {
    cube match {
      case rdd1 if cube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].withContext(_.localCheckpoint())
      case rdd2 if cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].withContext(_.localCheckpoint())
      case _ => throw new IllegalArgumentException(s"Unsupported cube type for local checkpoint: ${cube}")
    }
  }

  def withResources(cube: Object, resources: ResourceProfile): Object = {
    cube match {
      case rdd1 if cube.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].withContext(_.withResources(resources))
      case rdd2 if cube.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey] =>
        rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].withContext(_.withResources(resources))
      case _ => throw new IllegalArgumentException(s"Unsupported cube type for withResources: ${cube}")
    }
  }

}
