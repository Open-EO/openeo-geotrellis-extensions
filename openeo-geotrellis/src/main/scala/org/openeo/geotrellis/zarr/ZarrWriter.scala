package org.openeo.geotrellis.zarr

import com.fasterxml.jackson.databind.{ObjectMapper, SerializationFeature}
import dev.zarr.zarrjava.core.Attributes
import dev.zarr.zarrjava.store.{S3Store, Store}
import dev.zarr.zarrjava.v3.{Array => ZArray, DataType => ZDataType}
import geotrellis.layer.{Boundable, SpaceTimeKey, SpatialComponent, SpatialKey, TileLayerMetadata}
import geotrellis.raster.crop.Crop.Options
import geotrellis.raster.{BitCellType, ByteCellType, ByteConstantNoDataCellType, ByteUserDefinedNoDataCellType, CellType, CroppedTile, DoubleArrayTile, DoubleCellType, DoubleConstantNoDataCellType, DoubleUserDefinedNoDataCellType, FloatArrayTile, FloatCellType, FloatConstantNoDataCellType, FloatUserDefinedNoDataCellType, GridBounds, IntCellType, IntConstantNoDataCellType, IntUserDefinedNoDataCellType, MultibandTile, NODATA, ShortCellType, ShortConstantNoDataCellType, ShortUserDefinedNoDataCellType, Tile, UByteCellType, UByteConstantNoDataCellType, UByteUserDefinedNoDataCellType, UShortCellType, UShortConstantNoDataCellType, UShortUserDefinedNoDataCellType, byteNODATA, doubleNODATA, floatNODATA, shortNODATA, ubyteNODATA, ushortNODATA}
import geotrellis.spark._
import geotrellis.store.s3.AmazonS3URI
import geotrellis.vector.{Extent, ProjectedExtent}
import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.{AccumulatorV2, LongAccumulator}
import org.openeo.geotrellis.GeneralUtils.fixBboxLargerThanWorld
import org.openeo.geotrellis.OutputPreprocessing
import org.openeo.geotrellis.creo.CreoS3Utils
import org.openeo.geotrellis.sharding.ShardPlan
import org.openeo.geotrellis.stac.{Asset, Item, MediaType, formatDate}
import org.slf4j.LoggerFactory
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{CopyObjectRequest, Delete, DeleteObjectsRequest, ListObjectsV2Request, ObjectIdentifier}

import java.nio.ByteBuffer
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.{Instant, ZoneOffset, ZonedDateTime}
import java.util.{Collections, UUID}
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

/** Accumulator that collects distinct epoch-millisecond timestamps written by a shard without a second Spark job. */
private[zarr] class InstantSetAccumulator extends AccumulatorV2[Long, java.util.HashSet[Long]] {
  private val instants = new java.util.HashSet[Long]()

  override def isZero: Boolean = instants.isEmpty

  override def copy(): AccumulatorV2[Long, java.util.HashSet[Long]] = {
    val copied = new InstantSetAccumulator
    copied.instants.addAll(this.instants)
    copied
  }

  override def reset(): Unit = instants.clear()

  override def add(v: Long): Unit = instants.add(v)

  override def merge(other: AccumulatorV2[Long, java.util.HashSet[Long]]): Unit = instants.addAll(other.value)

  override def value: java.util.HashSet[Long] = instants
}

private[zarr] final case class TileSlice(
  dstT: Int,
  dstRow: Int,
  dstCol: Int,
  rows: Int,
  cols: Int,
  data: AnyRef
) extends Serializable

object ZarrWriter {

  private val logger = LoggerFactory.getLogger(ZarrWriter.getClass)

  val ZarrFormat: Int = 3
  val ZstdLevel: Int = 3
  val MetadataFileName: String = "zarr.json"
  private[zarr] val StagingDirName: String = ".shard_staging"

  private lazy val objectMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)

  /** Hook for overriding S3 client creation in unit tests; defaults to [[CreoS3Utils.getS3Client]]. */
  private[zarr] var s3ClientProvider: AmazonS3URI => S3Client = CreoS3Utils.getS3Client

  private def normalizePath(path: String): String =
    if (CreoS3Utils.isS3(path)) path.replaceFirst("(?i)s3:/(?!/)", "s3://").stripSuffix("/")
    else path

  private def toS3Uri(path: String): AmazonS3URI =
    new AmazonS3URI(normalizePath(path))

  private def s3KeyPrefix(uri: AmazonS3URI): String =
    Option(uri.getKey).map(_.stripPrefix("/").stripSuffix("/")).filter(_.nonEmpty).map(_ + "/").getOrElse("")

  private def childPath(path: String, child: String): String =
    if (CreoS3Utils.isS3(path)) s"${normalizePath(path)}/$child"
    else Paths.get(path, child).toString

  private[zarr] def openStore(path: String): Store = {
    if (CreoS3Utils.isS3(path)) {
      val uri = toS3Uri(path)
      val prefix = Option(uri.getKey).map(_.stripPrefix("/").stripSuffix("/")).filter(_.nonEmpty).orNull
      new S3Store(s3ClientProvider(uri), uri.getBucket, prefix)
    } else {
      new AtomicFilesystemStore(path)
    }
  }

  def saveZarr(rdd: MultibandTileLayerRDD[SpaceTimeKey], path: String, zarrOptions: ZarrOptions): Item = {
    saveZarrGeneric(rdd, path, zarrOptions)
  }

  def saveZarrSpatial(rdd: MultibandTileLayerRDD[SpatialKey], path: String, zarrOptions: ZarrOptions): Item = {
    saveZarrGeneric(rdd, path, zarrOptions)
  }

  def saveZarrGeneric[K: SpatialComponent: Boundable: ClassTag](inputRdd: MultibandTileLayerRDD[K], path: String, zarrOptions: ZarrOptions): Item = {
    // Tiles are written by key index, so the layout must start at the (cropped) extent used for the coordinates.
    val (gridBounds, croppedExtent, preprocessed) = OutputPreprocessing.preProcess(inputRdd, zarrOptions.cropBounds, retainNoDataTiles = true, alignLayoutToCrop = true)
    val rdd: MultibandTileLayerRDD[K] = ContextRDD(preprocessed, preprocessed.metadata)
    rdd.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val rows = gridBounds.height
      val cols = gridBounds.width
      val bandNames = bandNamesOf(path, zarrOptions)

      val metadata = rdd.metadata
      val cellType = metadata.cellType
      val (zarrType: String, fillValue: Option[Number]) = toZarrType(cellType)
      val tileRows = metadata.tileRows
      val tileCols = metadata.tileCols

      val timeAxis = timeAxisOf(rdd.keys.collect())
      val hasTemp = timeAxis.isDefined
      val shape = timeAxis.map(instants => instants.length +: Array(rows, cols)).getOrElse(Array(rows, cols))
      val (nodeNames, shardShape, _) = writeStoreStructure(path, metadata, zarrOptions, croppedExtent, rows, cols, bandNames, timeAxis, timeAxisInAttributes = false)
      val timeValues: Map[Long, Int] = timeAxis.map(_.zipWithIndex.toMap).getOrElse(Map.empty)

      val (blockY, blockX) = if (hasTemp) (shardShape(1), shardShape(2)) else (shardShape(0), shardShape(1))
      val spatialBlocks = math.max(1L, ((rows + blockY - 1) / blockY).toLong * ((cols + blockX - 1) / blockX))
      writeBlocks(rdd, path, bandNames, rows, cols, tileRows, tileCols, shape, shardShape, hasTemp,
        cellType, zarrType, fillValue, timeValues, pixelRowOffset = 0, pixelColOffset = 0,
        clipY0 = 0, clipX0 = 0, clipY1 = rows, clipX1 = cols, spatialBlockCount = spatialBlocks, counter = None)

      writeRootGroup(path, nodeNames)

      buildItem(path, cellType, ProjectedExtent(croppedExtent, metadata.crs), timeAxis.getOrElse(Array.emptyLongArray),
        zarrOptions.startDatetime, zarrOptions.endDatetime)
    } finally {
      rdd.unpersist(blocking = false)
    }
  }

  /**
   * Initialises a sharded temporal Zarr v3 store on the driver before any shard runs, so all shards can run in
   * parallel in a single Spark job each.
   *
   * - If `zarrOptions.timeAxis` is set (direct mode), creates the final array and coordinate metadata immediately;
   *   shards write directly to their final shard paths (`c/<bt>/<by>/<bx>`).
   * - If `zarrOptions.timeAxis` is not set (staged mode), creates staging arrays under `.shard_staging`; shards write
   *   complete Zarr v3 shard files keyed by epoch millisecond (`c/<instant>/<by>/<bx>`) and [[finalizeZarr]] assembles
   *   the global sorted time axis and moves the per-instant directories into place. Staged mode requires temporal
   *   `shard_size` and `chunk_size` of 1.
   */
  def initZarr(metadata: TileLayerMetadata[SpaceTimeKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    val plan = zarrOptions.shardPlan.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard plan was set"))
    if (metadata.tileCols != plan.tileCols || metadata.tileRows != plan.tileRows) {
      throw new IllegalStateException(s"save_result zarr: layer has ${metadata.tileCols}x${metadata.tileRows} pixel tiles, but ${plan.tileCols}x${plan.tileRows} was planned")
    }
    val effectiveOptions = alignOptionsToPlan(zarrOptions, plan)
    val bandNames = bandNamesOf(path, effectiveOptions)
    val cellType = metadata.cellType
    val outputExtent = Some(ProjectedExtent(plan.outputExtent, plan.crs))
    effectiveOptions.timeAxis match {
      case Some(instants) =>
        logger.info(s"Initialising sharded Zarr store at $path in direct mode (${instants.length} known instants)")
        val (nodeNames, shardShape, innerChunkShape) =
          writeStoreStructure(path, metadata, effectiveOptions, plan.outputExtent, plan.rows, plan.cols, bandNames, Some(instants), timeAxisInAttributes = true)
        new ZarrShardResult(cellType, bandNames, hasTimeDimension = true, instants, initialisedOutput = true, 0L, nodeNames.toArray,
          stagedContext = None, outputExtent = outputExtent, startDatetime = effectiveOptions.startDatetime,
          endDatetime = effectiveOptions.endDatetime, shardShape = shardShape, innerChunkShape = innerChunkShape)

      case None =>
        val requestedShardT = effectiveOptions.shardSize.getOrElse("t", ZarrOptions.DefaultShardSizeT)
        val requestedChunkT = effectiveOptions.chunkSize.getOrElse("t", ZarrOptions.DefaultChunkSizeT)
        if (requestedShardT != 1 || requestedChunkT != 1) {
          throw new IllegalArgumentException(
            s"save_result zarr: staged time-axis assembly requires temporal shard_size and chunk_size of 1, " +
              s"but got shard_size.t=$requestedShardT, chunk_size.t=$requestedChunkT")
        }
        logger.info(s"Initialising sharded Zarr store at $path in staged mode (time axis will be assembled at finalize)")
        val (zarrType: String, fillValue: Option[Number]) = toZarrType(cellType)
        val stagingPath = childPath(path, StagingDirName)
        val dataAttributes = new dataAttribute(metadata, plan.outputExtent, plan.rows, plan.cols, effectiveOptions, hasTempDim = true)
        val noDataAttributes: Map[String, Object] =
          fillValue.map(v => Map[String, Object]("_FillValue" -> fillValueJson(zarrType, Some(v)))).getOrElse(Map.empty)
        val shape = Array(1, plan.rows, plan.cols)
        val (shardShape, innerChunkShape) = resolveBlockLayout(shape, metadata.tileRows, metadata.tileCols, hasTemp = true, effectiveOptions, zarrType)
        for (bandName <- bandNames) {
          createArray(stagingPath, bandName, shape, shardShape, zarrType, fillValueJson(zarrType, fillValue),
            dataAttributes, noDataAttributes, Some(innerChunkShape))
        }
        new ZarrShardResult(cellType, bandNames, hasTimeDimension = true, Array.emptyLongArray, initialisedOutput = true, 0L, Array.empty[String],
          stagedContext = Some(StagedZarrContext(plan, metadata, effectiveOptions)), outputExtent = outputExtent,
          startDatetime = effectiveOptions.startDatetime, endDatetime = effectiveOptions.endDatetime,
          shardShape = shardShape, innerChunkShape = innerChunkShape)
    }
  }

  /** Initialises a sharded spatial (non-temporal) Zarr v3 store on the driver before any shard runs. */
  def initZarrSpatial(metadata: TileLayerMetadata[SpatialKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    val plan = zarrOptions.shardPlan.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard plan was set"))
    if (metadata.tileCols != plan.tileCols || metadata.tileRows != plan.tileRows) {
      throw new IllegalStateException(s"save_result zarr: layer has ${metadata.tileCols}x${metadata.tileRows} pixel tiles, but ${plan.tileCols}x${plan.tileRows} was planned")
    }
    val effectiveOptions = alignOptionsToPlan(zarrOptions, plan)
    val bandNames = bandNamesOf(path, effectiveOptions)
    val (nodeNames, shardShape, innerChunkShape) =
      writeStoreStructure(path, metadata, effectiveOptions, plan.outputExtent, plan.rows, plan.cols, bandNames, timeAxis = None, timeAxisInAttributes = false)
    new ZarrShardResult(metadata.cellType, bandNames, hasTimeDimension = false, Array.emptyLongArray, initialisedOutput = true, 0L, nodeNames.toArray,
      stagedContext = None, outputExtent = Some(ProjectedExtent(plan.outputExtent, plan.crs)),
      startDatetime = effectiveOptions.startDatetime, endDatetime = effectiveOptions.endDatetime,
      shardShape = shardShape, innerChunkShape = innerChunkShape)
  }

  /**
   * Writes one shard of a larger Zarr v3 sharded output: only the tiles of the shard are assembled and written into
   * their Zarr v3 shard file(s) at the position they have in the complete output (see
   * [[org.openeo.geotrellis.sharding.ShardPlanner.planShards]]), without realigning the layout.
   *
   * When initialised via [[initZarr]] (or [[initZarrSpatial]]) and passed as `reference`:
   * - in direct mode, shards write directly to their final shard paths in a single Spark job;
   * - in staged mode, shards write to `.shard_staging` keyed by epoch millisecond and report their instants in
   *   `ZarrShardResult.timeAxis` for [[finalizeZarr]] to assemble the global sorted time axis.
   *
   * When called without a `reference`, the first shard with data creates the store structure and determines the time axis.
   */
  def saveZarrShard(rdd: MultibandTileLayerRDD[SpaceTimeKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    saveZarrShardGeneric(rdd, path, zarrOptions)
  }

  def saveZarrShardSpatial(rdd: MultibandTileLayerRDD[SpatialKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    saveZarrShardGeneric(rdd, path, zarrOptions)
  }

  def saveZarrShardGeneric[K: SpatialComponent: Boundable: ClassTag](inputRdd: MultibandTileLayerRDD[K], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    val plan = zarrOptions.shardPlan.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard plan was set"))
    val shard = zarrOptions.shard.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard was set"))
    val metadata = inputRdd.metadata
    if (metadata.crs != plan.crs) {
      throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has CRS ${metadata.crs}, but ${plan.crs} was planned")
    }
    if (metadata.tileCols != plan.tileCols || metadata.tileRows != plan.tileRows) {
      throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has ${metadata.tileCols}x${metadata.tileRows} pixel tiles, but ${plan.tileCols}x${plan.tileRows} was planned")
    }
    val (pixelRowOffset, pixelColOffset) = plan.pixelOffset(metadata.layout).getOrElse(
      throw new IllegalStateException(s"save_result zarr: the layout ${metadata.layout.extent} of shard ${shard.index} is not aligned with the output grid at ${plan.outputExtent}"))

    val effectiveOptions = alignOptionsToPlan(zarrOptions, plan)
    val bandNames = bandNamesOf(path, effectiveOptions)
    val cellType = metadata.cellType
    val (zarrType: String, fillValue: Option[Number]) = toZarrType(cellType)
    logger.info(s"Writing Zarr shard ${shard.index} (tiles ${shard.tileBounds}, pixelOffset ($pixelRowOffset, $pixelColOffset)) with cellType: $cellType, zarrType: $zarrType, fillValue: $fillValue")

    val tileRows = metadata.tileRows
    val tileCols = metadata.tileCols
    val tileLayout = metadata.tileLayout
    val chunkBounds = shard.tileBounds
    val shardY0 = chunkBounds.rowMin * tileRows
    val shardX0 = chunkBounds.colMin * tileCols
    val shardY1 = math.min((chunkBounds.rowMax + 1) * tileRows, plan.rows)
    val shardX1 = math.min((chunkBounds.colMax + 1) * tileCols, plan.cols)
    val tileAligned = pixelRowOffset % tileRows == 0 && pixelColOffset % tileCols == 0

    val shardRdd =
      if (tileAligned) {
        val rowOffset = pixelRowOffset / tileRows
        val colOffset = pixelColOffset / tileCols
        // like the unsharded save: whatever lies beyond the output extent becomes nodata, so border shards are identical
        inputRdd
          .crop(plan.outputExtent, Options(force = false))
          // only the tiles of the shard, by their position in the output tile grid
          .filter { case (k, _) =>
            val spatialKey = spatialKeyOf(k)
            chunkBounds.contains(spatialKey.col + colOffset, spatialKey.row + rowOffset)
          }
          .map { case (k, multibandTile) =>
            // tiles are kept at their full size, also at the border of the extent
            (k, multibandTile.mapBands((_: Int, t: Tile) => CroppedTile(t, GridBounds(0, 0, tileLayout.tileCols - 1, tileLayout.tileRows - 1))))
          }
      } else {
        // Layout is pixel-aligned rather than tile-aligned: avoid RDD.crop(outputExtent), which would shift
        // top/left partial tiles; writeAssembledBlocks clips each tile to [shardY0, shardY1) x [shardX0, shardX1)
        // (a subset of [0, plan.rows) x [0, plan.cols)) and leaves pixels beyond the output extent at fillValue.
        inputRdd
          .filter { case (k, _) =>
            val spatialKey = spatialKeyOf(k)
            val tileY0 = spatialKey.row * tileRows + pixelRowOffset
            val tileX0 = spatialKey.col * tileCols + pixelColOffset
            tileY0 + tileRows > shardY0 && tileY0 < shardY1 &&
              tileX0 + tileCols > shardX0 && tileX0 < shardX1
          }
          .map { case (k, multibandTile) =>
            (k, multibandTile.mapBands((_: Int, t: Tile) =>
              if (t.cols == tileCols && t.rows == tileRows) t
              else CroppedTile(t, GridBounds(0, 0, tileLayout.tileCols - 1, tileLayout.tileRows - 1))
            ))
          }
      }
    val tileCounter = inputRdd.sparkContext.longAccumulator(s"zarr tiles of shard ${shard.index}")

    effectiveOptions.reference match {
      case Some(reference) =>
        val shardZarrType = zarrTypeDescription(cellType)
        val outputZarrType = zarrTypeDescription(reference.cellType)
        if (shardZarrType != outputZarrType) {
          throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has cell type $cellType ($shardZarrType), but the output was initialised with ${reference.cellType} ($outputZarrType)")
        }
        if (!reference.bandNames.sameElements(bandNames)) {
          throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has bands ${bandNames.mkString(",")}, but the output was initialised with ${reference.bandNames.mkString(",")}")
        }
        if (reference.isStaged) {
          val shape = Array(1, plan.rows, plan.cols)
          val (shardShape, innerChunkShape) =
            if (reference.shardShape.nonEmpty) (reference.shardShape, reference.innerChunkShape)
            else resolveBlockLayout(shape, tileRows, tileCols, hasTemp = true, effectiveOptions, zarrType)
          val instantAcc = new InstantSetAccumulator
          inputRdd.sparkContext.register(instantAcc, s"zarr instants of shard ${shard.index}")
          val stagingPath = childPath(path, StagingDirName)
          writeBlocks(shardRdd, stagingPath, bandNames, plan.rows, plan.cols, tileRows, tileCols, shape, shardShape,
            hasTemp = true, cellType, zarrType, fillValue, Map.empty, pixelRowOffset, pixelColOffset,
            shardY0, shardX0, shardY1, shardX1,
            spatialBlockCount = 1L, counter = Some(tileCounter), stagedInstants = Some(instantAcc))
          val shardInstants = instantAcc.value.asScala.toArray.sorted
          new ZarrShardResult(reference.cellType, reference.bandNames, hasTimeDimension = true, shardInstants,
            initialisedOutput = false, tileCounter.sum, Array.empty[String], stagedContext = None,
            shardShape = shardShape, innerChunkShape = innerChunkShape)
        } else {
          val shape =
            if (reference.hasTimeDimension) Array(reference.timeAxis.length, plan.rows, plan.cols)
            else Array(plan.rows, plan.cols)
          val (shardShape, innerChunkShape) = resolveBlockLayout(shape, tileRows, tileCols, reference.hasTimeDimension, effectiveOptions, zarrType)
          if (reference.shardShape.nonEmpty && !reference.shardShape.sameElements(shardShape)) {
            throw new IllegalStateException(
              s"save_result zarr: shard ${shard.index} resolved shard shape ${shardShape.mkString("[", ", ", "]")}, " +
                s"but the output was initialised with ${reference.shardShape.mkString("[", ", ", "]")}")
          }
          writeBlocks(shardRdd, path, bandNames, plan.rows, plan.cols, tileRows, tileCols, shape, shardShape,
            reference.hasTimeDimension, cellType, zarrType, fillValue, reference.timeIndex, pixelRowOffset, pixelColOffset,
            shardY0, shardX0, shardY1, shardX1,
            spatialBlockCount = 1L, counter = Some(tileCounter))
          new ZarrShardResult(reference.cellType, reference.bandNames, reference.hasTimeDimension, reference.timeAxis,
            initialisedOutput = false, tileCounter.sum, reference.nodeNames, stagedContext = None,
            shardShape = shardShape, innerChunkShape = innerChunkShape)
        }

      case None =>
        shardRdd.persist(StorageLevel.MEMORY_AND_DISK)
        try {
          // computes and caches the shard
          val keys = shardRdd.keys.collect()
          if (keys.isEmpty) {
            logger.info(s"Zarr shard ${shard.index} has no data")
            new ZarrShardResult(cellType, bandNames, hasTimeDimension = false, Array.emptyLongArray, initialisedOutput = false, 0L, Array.empty[String])
          } else {
            val timeAxis = timeAxisOf(keys)
            val hasTemp = timeAxis.isDefined
            val shape = timeAxis.map(instants => instants.length +: Array(plan.rows, plan.cols)).getOrElse(Array(plan.rows, plan.cols))
            val (nodeNames, shardShape, innerChunkShape) = writeStoreStructure(path, metadata, effectiveOptions, plan.outputExtent, plan.rows, plan.cols, bandNames, timeAxis, timeAxisInAttributes = true)
            val timeValues: Map[Long, Int] = timeAxis.map(_.zipWithIndex.toMap).getOrElse(Map.empty)
            writeBlocks(shardRdd, path, bandNames, plan.rows, plan.cols, tileRows, tileCols, shape, shardShape,
              hasTemp, cellType, zarrType, fillValue, timeValues, pixelRowOffset, pixelColOffset,
              shardY0, shardX0, shardY1, shardX1,
              spatialBlockCount = 1L, counter = Some(tileCounter))
            new ZarrShardResult(cellType, bandNames, hasTemp, timeAxis.getOrElse(Array.emptyLongArray),
              initialisedOutput = true, tileCounter.sum, nodeNames.toArray, stagedContext = None,
              outputExtent = Some(ProjectedExtent(plan.outputExtent, plan.crs)),
              startDatetime = effectiveOptions.startDatetime, endDatetime = effectiveOptions.endDatetime,
              shardShape = shardShape, innerChunkShape = innerChunkShape)
          }
        } finally {
          shardRdd.unpersist()
        }
    }
  }

  /** Marks a non-staged sharded output as complete by writing its root group with consolidated metadata, returning its STAC item. */
  def finalizeZarr(path: String, initialisingShard: ZarrShardResult): Item = {
    finalizeZarr(path, initialisingShard, Collections.emptyList())
  }

  /**
   * Marks a sharded output as complete and returns the STAC [[Item]] describing the complete store (matching [[saveZarr]]).
   *
   * For direct-mode stores, writes the root group with consolidated metadata.
   * For staged-mode stores, assembles the global sorted time axis from `shardResults`, writes the final array and
   * coordinate metadata, moves the staged per-instant shard directories into `c/<t_idx>`, removes `.shard_staging`,
   * and writes the root group with consolidated metadata.
   */
  def finalizeZarr(path: String, initialisingShard: ZarrShardResult, shardResults: java.util.List[ZarrShardResult]): Item = {
    if (!initialisingShard.initialisedOutput) {
      throw new IllegalArgumentException("save_result zarr: the shard to finalize with did not initialise the output")
    }
    val finalTimeAxis: Array[Long] = initialisingShard.stagedContext match {
      case None =>
        writeRootGroup(path, initialisingShard.nodeNames.toSeq)
        initialisingShard.timeAxis

      case Some(ctx) =>
        val allInstants = (initialisingShard.timeAxis.iterator ++ shardResults.asScala.iterator.flatMap(_.timeAxis.iterator)).toArray.distinct.sorted
        if (allInstants.isEmpty) {
          throw new IllegalStateException("save_result zarr: cannot finalize staged output with no timestamps")
        }
        val (nodeNames, _, _) = writeStoreStructure(path, ctx.metadata, ctx.zarrOptions, ctx.plan.outputExtent, ctx.plan.rows, ctx.plan.cols,
          initialisingShard.bandNames, Some(allInstants), timeAxisInAttributes = true)
        if (CreoS3Utils.isS3(path)) {
          moveStagedChunksOnS3(path, initialisingShard.bandNames, allInstants)
        } else {
          val stagingRoot = Paths.get(path, StagingDirName)
          for (bandName <- initialisingShard.bandNames) {
            for ((instant, timeIdx) <- allInstants.zipWithIndex) {
              val src = stagingRoot.resolve(bandName).resolve("c").resolve(instant.toString)
              if (Files.exists(src)) {
                val dst = Paths.get(path, bandName, "c", timeIdx.toString)
                Files.createDirectories(dst.getParent)
                moveDirectory(src, dst)
              }
            }
          }
          deleteRecursively(stagingRoot)
        }
        writeRootGroup(path, nodeNames)
        allInstants
    }
    val projectedExtent = initialisingShard.outputExtent.getOrElse(
      throw new IllegalStateException("save_result zarr: output extent missing on initialising shard"))
    buildItem(path, initialisingShard.cellType, projectedExtent, finalTimeAxis,
      initialisingShard.startDatetime, initialisingShard.endDatetime)
  }

  private def buildItem(path: String, cellType: CellType, projectedExtent: ProjectedExtent,
                        timeInstants: Array[Long], fallbackStart: String, fallbackEnd: String): Item = {
    val (startDatetime, endDatetime) =
      if (timeInstants.nonEmpty) {
        (formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeInstants.min), ZoneOffset.UTC)),
          formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeInstants.max), ZoneOffset.UTC)))
      } else (fallbackStart, fallbackEnd)
    Item(id = UUID.randomUUID().toString, datetime = null,
      projectedExtent = ProjectedExtent(fixBboxLargerThanWorld(projectedExtent.extent, projectedExtent.crs), projectedExtent.crs),
      // TODO: zipping (if requested) is done by the caller, which then has to update this asset's href and type.
      assets = Collections.singletonMap("openEO", Asset(normalizePath(path), cellType, MediaType.Zarr)),
      startDatetime = startDatetime, endDatetime = endDatetime)
  }

  /** Removes an unfinalized sharded Zarr output directory or S3 prefix (e.g. when all shards were empty or a shard failed). */
  def abortZarr(path: String): Unit = {
    if (CreoS3Utils.isS3(path)) {
      val uri = toS3Uri(path)
      val prefix = s3KeyPrefix(uri)
      if (prefix.nonEmpty) {
        deleteS3Prefix(s3ClientProvider(uri), uri.getBucket, prefix)
      }
    } else {
      deleteRecursively(Paths.get(path))
    }
  }

  private def moveStagedChunksOnS3(path: String, bandNames: Array[String], allInstants: Array[Long]): Unit = {
    val uri = toS3Uri(path)
    val client = s3ClientProvider(uri)
    val bucket = uri.getBucket
    val basePrefix = s3KeyPrefix(uri)
    val instantToIndex = allInstants.zipWithIndex.toMap

    for (bandName <- bandNames) {
      val stagedChunksPrefix = s"$basePrefix$StagingDirName/$bandName/c/"
      val listReq = ListObjectsV2Request.builder().bucket(bucket).prefix(stagedChunksPrefix).build()
      for (page <- client.listObjectsV2Paginator(listReq).asScala) {
        for (obj <- page.contents().asScala) {
          val srcKey = obj.key()
          val rel = srcKey.stripPrefix(stagedChunksPrefix)
          val slash = rel.indexOf('/')
          if (slash > 0) {
            val instant = rel.substring(0, slash).toLong
            val timeIdx = instantToIndex.getOrElse(instant,
              throw new IllegalStateException(s"save_result zarr: staged object $srcKey has instant $instant not in global time axis"))
            val dstKey = s"$basePrefix$bandName/c/$timeIdx/${rel.substring(slash + 1)}"
            client.copyObject(CopyObjectRequest.builder()
              .sourceBucket(bucket).sourceKey(srcKey)
              .destinationBucket(bucket).destinationKey(dstKey)
              .build())
          }
        }
      }
    }
    deleteS3Prefix(client, bucket, s"$basePrefix$StagingDirName/")
  }

  private def deleteS3Prefix(client: S3Client, bucket: String, prefix: String): Unit = {
    val listReq = ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).build()
    for (page <- client.listObjectsV2Paginator(listReq).asScala) {
      val objs = page.contents().asScala.map(o => ObjectIdentifier.builder().key(o.key()).build())
      if (objs.nonEmpty) {
        for (batch <- objs.grouped(1000)) {
          client.deleteObjects(DeleteObjectsRequest.builder()
            .bucket(bucket)
            .delete(Delete.builder().objects(batch.asJava).build())
            .build())
        }
      }
    }
  }

  private def moveDirectory(src: Path, dst: Path): Unit = {
    try {
      Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING)
    } catch {
      case _: java.io.IOException =>
        // Fallback if renaming a directory fails on a non-standard filesystem
        val stream = Files.walk(src)
        try {
          stream.iterator().asScala.foreach { p =>
            val target = dst.resolve(src.relativize(p))
            if (Files.isDirectory(p)) {
              Files.createDirectories(target)
            } else {
              Files.createDirectories(target.getParent)
              Files.move(p, target, StandardCopyOption.REPLACE_EXISTING)
            }
          }
        } finally {
          stream.close()
        }
        deleteRecursively(src)
    }
  }

  private def deleteRecursively(root: Path): Unit = {
    if (!Files.exists(root)) return
    val stream = Files.walk(root)
    try {
      stream.sorted(java.util.Comparator.reverseOrder()).iterator().asScala.foreach(Files.deleteIfExists)
    } finally {
      stream.close()
    }
  }

  /**
   * Aligns `zarrOptions.shardSize` with the spatial shard dimensions of `plan` so each Spark shard job owns
   * disjoint Zarr v3 shard files. Defaults unset `"y"`/`"x"` to `plan.shardRows`/`plan.shardCols` and rejects
   * explicit spatial shard sizes that disagree with a multi-shard plan.
   */
  private[zarr] def alignOptionsToPlan(zarrOptions: ZarrOptions, plan: ShardPlan): ZarrOptions = {
    zarrOptions.shardSize.get("y").foreach { explicitY =>
      if (plan.rows > plan.shardRows && explicitY != plan.shardRows) {
        throw new IllegalArgumentException(
          s"save_result zarr: shard_size.y ($explicitY) does not match planned shard height (${plan.shardRows})")
      }
    }
    zarrOptions.shardSize.get("x").foreach { explicitX =>
      if (plan.cols > plan.shardCols && explicitX != plan.shardCols) {
        throw new IllegalArgumentException(
          s"save_result zarr: shard_size.x ($explicitX) does not match planned shard width (${plan.shardCols})")
      }
    }
    val mergedShardSize =
      Map("y" -> plan.shardRows, "x" -> plan.shardCols) ++ zarrOptions.shardSize
    if (mergedShardSize == zarrOptions.shardSize) {
      zarrOptions
    } else {
      val copy = new ZarrOptions
      copy.bandNames = zarrOptions.bandNames
      copy.numberBands = zarrOptions.numberBands
      copy.shardSize = mergedShardSize
      copy.chunkSize = zarrOptions.chunkSize
      copy.shardPlan = zarrOptions.shardPlan
      copy.shard = zarrOptions.shard
      copy.reference = zarrOptions.reference
      copy.timeAxis = zarrOptions.timeAxis
      copy.temporalExtent = zarrOptions.temporalExtent
      copy.cropBounds = zarrOptions.cropBounds
      copy.addBandStatistics = zarrOptions.addBandStatistics
      copy.retainNoDataTiles = zarrOptions.retainNoDataTiles
      copy
    }
  }

  /**
   * Resolves the Zarr v3 shard shape (outer `chunk_shape`) and inner `chunk_shape` for the `sharding_indexed` codec.
   *
   * Each shard dimension is clamped to `ceil(arrayDim / chunkDim) * chunkDim` so small outputs do not allocate
   * oversized shard buffers while preserving `shardDim % chunkDim == 0`.
   */
  private[zarr] def resolveBlockLayout(
    shape: Array[Int],
    tileRows: Int,
    tileCols: Int,
    hasTemp: Boolean,
    zarrOptions: ZarrOptions,
    zarrType: String
  ): (Array[Int], Array[Int]) = {
    val dims = if (hasTemp) Array("t", "y", "x") else Array("y", "x")
    val defaultChunks =
      if (hasTemp) Array(ZarrOptions.DefaultChunkSizeT, tileRows, tileCols)
      else Array(tileRows, tileCols)
    val defaultShards =
      if (hasTemp) Array(ZarrOptions.DefaultShardSizeT, ZarrOptions.DefaultShardSizeY, ZarrOptions.DefaultShardSizeX)
      else Array(ZarrOptions.DefaultShardSizeY, ZarrOptions.DefaultShardSizeX)

    val innerChunks = dims.zipWithIndex.map { case (dim, idx) =>
      val value = zarrOptions.chunkSize.getOrElse(dim, defaultChunks(idx))
      if (value <= 0) {
        throw new IllegalArgumentException(s"save_result zarr: chunk_size for dimension '$dim' must be positive, got $value")
      }
      value
    }

    val shardShape = dims.zipWithIndex.map { case (dim, idx) =>
      val chunkDim = innerChunks(idx)
      val configuredShard = zarrOptions.shardSize.get(dim) match {
        case Some(explicit) =>
          if (explicit <= 0 || explicit % chunkDim != 0) {
            throw new IllegalArgumentException(
              s"save_result zarr: shard_size for dimension '$dim' ($explicit) must be a positive multiple of chunk_size ($chunkDim)")
          }
          explicit
        case None =>
          val defVal = defaultShards(idx)
          if (defVal < chunkDim) chunkDim else (defVal / chunkDim) * chunkDim
      }
      val dimSize = math.max(1, shape(idx))
      val minFullCover = ((dimSize.toLong + chunkDim - 1L) / chunkDim) * chunkDim
      math.min(configuredShard.toLong, minFullCover).toInt
    }
    validateBlockBufferSize(shardShape, zarrType, "shard_size")
    (shardShape, innerChunks)
  }

  private def bytesPerValue(zarrType: String): Int = zarrType match {
    case "int8" | "uint8" => 1
    case "int16" | "uint16" => 2
    case "int32" | "float32" => 4
    case "int64" | "float64" => 8
  }

  private def validateBlockBufferSize(blockShape: Array[Int], zarrType: String, optionName: String): Unit = {
    val elements = blockShape.foldLeft(1L)((acc, d) =>
      if (acc > Int.MaxValue / math.max(1, d)) Long.MaxValue else acc * d
    )
    val bytes = if (elements == Long.MaxValue) Long.MaxValue else elements * bytesPerValue(zarrType)
    if (elements > Int.MaxValue || bytes > Int.MaxValue) {
      throw new IllegalArgumentException(
        s"save_result zarr: $optionName ${blockShape.mkString("[", ", ", "]")} for $zarrType exceeds maximum in-memory block size of 2 GiB")
    }
  }

  private def spatialKeyOf[K](k: K): SpatialKey = k match {
    case key: SpatialKey => key
    case key: SpaceTimeKey => key.spatialKey
    case other => throw new IllegalArgumentException(s"save_result zarr: unsupported key type ${other.getClass}")
  }

  /** Sorted distinct instants of the keys, if they have a time dimension. */
  private def timeAxisOf[K](keys: Array[K]): Option[Array[Long]] = keys match {
    case m: Array[SpaceTimeKey] => Some(m.map(_.temporalKey.instant).distinct.sorted)
    case _ => None
  }

  /** Names of the data arrays (one per band) of the store. */
  private def bandNamesOf(path: String, zarrOptions: ZarrOptions): Array[String] =
    if (zarrOptions.numberBands > 1) {
      checkBandNames(zarrOptions.bandNames)
      zarrOptions.bandNames
    } else Array(getGroupName(path))

  /**
   * Writes the structure of the store (all sharded data arrays and their coordinate arrays, but not the root group)
   * and returns `(nodeNames, shardShape, innerChunkShape)`.
   *
   * @param timeAxis             instants of the time dimension, if there is one
   * @param timeAxisInAttributes derive the temporal extent from the time axis instead of from the layer metadata
   */
  private def writeStoreStructure[K: SpatialComponent: Boundable: ClassTag](
    path: String,
    metadata: TileLayerMetadata[K],
    zarrOptions: ZarrOptions,
    extent: Extent,
    rows: Int,
    cols: Int,
    bandNames: Array[String],
    timeAxis: Option[Array[Long]],
    timeAxisInAttributes: Boolean
  ): (Seq[String], Array[Int], Array[Int]) = {
    val (zarrType: String, fillValue: Option[Number]) = toZarrType(metadata.cellType)
    val (xValues, yValues) = OutputPreprocessing.pixelCenterCoordinates(extent, metadata.cellwidth, metadata.cellheight, cols, rows)

    val shapeOri = Array[Int](rows, cols)
    val shape = timeAxis match {
      case Some(instants) =>
        writeCoordinate(path, "time", "int64", Long.box(0L), instants)
        instants.length +: shapeOri
      case None => shapeOri
    }
    val hasTime = timeAxis.isDefined
    val (shardShape, innerChunkShape) = resolveBlockLayout(shape, metadata.tileRows, metadata.tileCols, hasTime, zarrOptions, zarrType)
    logger.debug(
      s"Writing Zarr with bandNames: ${zarrOptions.bandNames.mkString("Array(", ", ", ")")}, " +
        s"cellType: ${metadata.cellType}, zarrType: $zarrType, fillValue: $fillValue, " +
        s"shardShape: ${shardShape.mkString("[", ", ", "]")}, " +
        s"chunkShape: ${innerChunkShape.mkString("[", ", ", "]")}"
    )

    val dataAttributes = new dataAttribute(metadata, extent, rows, cols, zarrOptions, hasTime, if (timeAxisInAttributes) timeAxis else None)
    // _FillValue lets xarray mask no-data; only set when the cell type defines no-data
    val noDataAttributes: Map[String, Object] =
      fillValue.map(v => Map[String, Object]("_FillValue" -> fillValueJson(zarrType, Some(v)))).getOrElse(Map.empty)
    for (bandName <- bandNames) {
      createArray(path, bandName, shape, shardShape, zarrType, fillValueJson(zarrType, fillValue),
        dataAttributes, noDataAttributes, Some(innerChunkShape))
    }

    writeCoordinate(path, "x", "float64", "NaN", xValues.toArray)
    writeCoordinate(path, "y", "float64", "NaN", yValues.toArray)

    val nodeNames = bandNames.toSeq ++ Seq("x", "y") ++ (if (hasTime) Seq("time") else Seq.empty)
    (nodeNames, shardShape, innerChunkShape)
  }

  private def zarrTypeDescription(cellType: CellType): (String, Object) = {
    val (zarrType, fillValue) = toZarrType(cellType)
    (zarrType, fillValueJson(zarrType, fillValue))
  }

  private def toZarrType(cellType: CellType): (String, Option[Number]) = {
    cellType match {
      case BitCellType => ("uint8", None)
      case ByteCellType => ("int8", None)
      case UByteCellType => ("uint8", None)
      case ShortCellType => ("int16", None)
      case UShortCellType => ("uint16", None)
      case IntCellType => ("int32", None)
      case FloatCellType => ("float32", None)
      case DoubleCellType => ("float64", None)
      case ByteConstantNoDataCellType => ("int8", Some(byteNODATA))
      case UByteConstantNoDataCellType => ("uint8", Some(ubyteNODATA))
      case ShortConstantNoDataCellType => ("int16", Some(shortNODATA))
      case UShortConstantNoDataCellType => ("uint16", Some(ushortNODATA))
      case IntConstantNoDataCellType => ("int32", Some(NODATA))
      case FloatConstantNoDataCellType => ("float32", Some(floatNODATA))
      case DoubleConstantNoDataCellType => ("float64", Some(doubleNODATA))
      case ct: ByteUserDefinedNoDataCellType => ("int8", Some(ct.noDataValue))
      case ct: UByteUserDefinedNoDataCellType => ("uint8", Some(ct.widenedNoData.asInt))
      case ct: ShortUserDefinedNoDataCellType => ("int16", Some(ct.noDataValue))
      case ct: UShortUserDefinedNoDataCellType => ("uint16", Some(ct.widenedNoData.asInt))
      case ct: IntUserDefinedNoDataCellType => ("int32", Some(ct.noDataValue))
      case ct: FloatUserDefinedNoDataCellType => ("float32", Some(ct.noDataValue))
      case ct: DoubleUserDefinedNoDataCellType => ("float64", Some(ct.noDataValue))
      case ct => throw new IllegalArgumentException(s"save_result zarr: unsupported cell type $ct")
    }
  }

  /** Zarr v3 JSON encoding of a fill value: NaN/Infinity are encoded as strings. */
  private def fillValueJson(zarrType: String, fillValue: Option[Number]): Object = {
    val value: Number = fillValue.getOrElse(Int.box(0))
    if (zarrType.startsWith("float")) {
      val d = value.doubleValue()
      if (d.isNaN) "NaN"
      else if (d.isPosInfinity) "Infinity"
      else if (d.isNegInfinity) "-Infinity"
      else Double.box(d)
    } else Long.box(value.longValue())
  }

  private def zarrDataType(zarrType: String): ZDataType = ZDataType.valueOf(zarrType.toUpperCase)

  /**
   * Writes the root group's zarr.json with the metadata of all nodes inlined as consolidated metadata.
   * Must be called last, so the consolidated metadata describes the complete store.
   * zarr-java does not write consolidated metadata, so it is assembled from the nodes' zarr.json files.
   */
  private def writeRootGroup(path: String, nodeNames: Seq[String]): Unit = {
    val store = openStore(path)
    val consolidated = new java.util.TreeMap[String, Object]()
    nodeNames.foreach { name =>
      val buf = store.resolve(name, MetadataFileName).readNonNull()
      val bytes = new Array[Byte](buf.remaining())
      buf.get(bytes)
      consolidated.put(name, objectMapper.readValue(bytes, classOf[java.util.LinkedHashMap[String, Object]]))
    }
    val consolidatedMetadata = new java.util.LinkedHashMap[String, Object]()
    consolidatedMetadata.put("kind", "inline")
    consolidatedMetadata.put("must_understand", java.lang.Boolean.FALSE)
    consolidatedMetadata.put("metadata", consolidated)

    val root = new java.util.LinkedHashMap[String, Object]()
    root.put("zarr_format", Int.box(ZarrFormat))
    root.put("node_type", "group")
    root.put("attributes", new java.util.LinkedHashMap[String, Object]())
    root.put("consolidated_metadata", consolidatedMetadata)
    val jsonBytes = objectMapper.writeValueAsBytes(root)
    try {
      store.resolve(MetadataFileName).set(ByteBuffer.wrap(jsonBytes))
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to write $MetadataFileName to $path : ${t.getMessage}", t)
        throw t
    }
  }

  /** Creates an array node (writes its zarr.json). */
  private def createArray(path: String, name: String, shape: Array[Int], chunkShape: Array[Int], zarrType: String,
                          fillValue: Object, attributes: ZarrAttributes,
                          extraAttributes: Map[String, Object] = Map.empty,
                          innerChunkShape: Option[Array[Int]] = None): ZArray = {
    val attributeMap = new Attributes()
    attributeMap.putAll(attributes.toMap)
    extraAttributes.foreach { case (k, v) => attributeMap.put(k, v) }
    try {
      val arrayMetadata = ZArray.metadataBuilder()
        .withShape(shape.map(_.toLong): _*)
        .withDataType(zarrDataType(zarrType))
        .withChunkShape(chunkShape: _*)
        .withFillValue(fillValue)
        .withCodecs(c => innerChunkShape match {
          case Some(inner) => c.withSharding(inner, innerC => innerC.withBytes("LITTLE").withZstd(ZstdLevel, false))
          case None => c.withBytes("LITTLE").withZstd(ZstdLevel, false)
        })
        .withDimensionNames(attributes.dimensionNames: _*)
        .withAttributes(attributeMap)
        .build()
      ZArray.create(openStore(path).resolve(name), arrayMetadata, true)
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to create array $name in $path : ${t.getMessage}", t)
        throw t
    }
  }

  /** Writes a 1D coordinate array as a single chunk. `values` must be an Array[Long] or Array[Double]. */
  private def writeCoordinate(path: String, name: String, zarrType: String, fillValue: Object, values: AnyRef): Unit = {
    val length = java.lang.reflect.Array.getLength(values)
    val array = createArray(path, name, Array(length), Array(length), zarrType, fillValue, new variableAttribute(name))
    array.write(Array(0L), ucar.ma2.Array.factory(zarrDataType(zarrType).getMA2DataType, Array(length), values), false)
  }

  /** Raw (no-data agnostic), row-major primitive array of a tile's pixel values. */
  private def toRawArray(tile: Tile, zarrType: String): AnyRef = {
    val raw = tile.toArrayTile().withNoData(None)
    zarrType match {
      case "int8" | "uint8" => raw.toArray().map(_.toByte)
      case "int16" | "uint16" => raw.toArray().map(_.toShort)
      case "int32" => raw.toArray()
      case "float32" => raw match {
        case t: FloatArrayTile => t.array
        case t => t.toArrayDouble().map(_.toFloat)
      }
      case "float64" => raw match {
        case t: DoubleArrayTile => t.array
        case t => t.toArrayDouble()
      }
    }
  }

  /** Raw (no-data agnostic), row-major values of a tile, as a ucar array of the given shape. */
  private def toUcarArray(tile: Tile, zarrType: String, shape: Array[Int]): ucar.ma2.Array = {
    ucar.ma2.Array.factory(zarrDataType(zarrType).getMA2DataType, shape, toRawArray(tile, zarrType))
  }

  private def allocateFilledBuffer(zarrType: String, length: Int, fillValue: Option[Number]): AnyRef = {
    zarrType match {
      case "int8" | "uint8" => Array.fill[Byte](length)(fillValue.map(_.byteValue()).getOrElse(0.toByte))
      case "int16" | "uint16" => Array.fill[Short](length)(fillValue.map(_.shortValue()).getOrElse(0.toShort))
      case "int32" => Array.fill[Int](length)(fillValue.map(_.intValue()).getOrElse(0))
      case "float32" => Array.fill[Float](length)(fillValue.map(_.floatValue()).getOrElse(0.0f))
      case "float64" => Array.fill[Double](length)(fillValue.map(_.doubleValue()).getOrElse(0.0d))
    }
  }

  private def copySliceIntoBuffer(slice: TileSlice, dstBuf: AnyRef, blockY: Int, blockX: Int): Unit = {
    val src = slice.data
    val copyCols = slice.cols
    var r = 0
    while (r < slice.rows) {
      val srcPos = r * copyCols
      val dstPos = (slice.dstT * blockY + (slice.dstRow + r)) * blockX + slice.dstCol
      System.arraycopy(src, srcPos, dstBuf, dstPos, copyCols)
      r += 1
    }
  }

  private def lookupTimeIndex(instant: Long, timeValues: Map[Long, Int]): Int =
    timeValues.getOrElse(instant,
      throw new IllegalStateException(s"save_result zarr: timestamp ${Instant.ofEpochMilli(instant)} is not part of the time axis"))

  private def writeBlocks[K](
    rdd: RDD[(K, MultibandTile)],
    path: String,
    bandNames: Array[String],
    rows: Int,
    cols: Int,
    tileRows: Int,
    tileCols: Int,
    shape: Array[Int],
    shardShape: Array[Int],
    hasTemp: Boolean,
    cellType: CellType,
    zarrType: String,
    fillValue: Option[Number],
    timeValues: Map[Long, Int],
    pixelRowOffset: Int,
    pixelColOffset: Int,
    clipY0: Int,
    clipX0: Int,
    clipY1: Int,
    clipX1: Int,
    spatialBlockCount: Long,
    counter: Option[LongAccumulator],
    stagedInstants: Option[InstantSetAccumulator] = None
  ): Unit = {
    val (blockT, blockY, blockX) =
      if (hasTemp) (shardShape(0), shardShape(1), shardShape(2))
      else (1, shardShape(0), shardShape(1))

    val tileAligned = pixelRowOffset % tileRows == 0 && pixelColOffset % tileCols == 0
    if (tileAligned && blockT == 1 && blockY == tileRows && blockX == tileCols) {
      // Each GeoTrellis tile maps 1:1 to a single Zarr shard: write directly without shuffling.
      writeTiles(rdd, path, bandNames, tileRows, tileCols, cellType, zarrType, timeValues,
        pixelRowOffset / tileRows, pixelColOffset / tileCols, counter, stagedInstants)
    } else {
      writeAssembledBlocks(
        rdd, path, bandNames, rows, cols, tileRows, tileCols,
        shape, shardShape, blockT, blockY, blockX, hasTemp,
        cellType, zarrType, fillValue, timeValues, pixelRowOffset, pixelColOffset,
        clipY0, clipX0, clipY1, clipX1, spatialBlockCount, counter, stagedInstants
      )
    }
  }

  /**
   * Direct fast path when each GeoTrellis tile maps 1:1 to an outer Zarr shard; `rowOffset` and `colOffset` are the
   * position (in tiles) of the layout in the output grid.
   */
  private def writeTiles[K](rdd: RDD[(K, MultibandTile)], path: String, bandNames: Array[String],
                            tileRows: Int, tileCols: Int, cellType: CellType, zarrType: String,
                            timeValues: Map[Long, Int], rowOffset: Int, colOffset: Int,
                            counter: Option[LongAccumulator],
                            stagedInstants: Option[InstantSetAccumulator] = None): Unit = {
    rdd.foreachPartition { partition =>
      if (partition.hasNext) {
        // Array handles are not serializable: open them once per partition.
        val store = openStore(path)
        val arrays = bandNames.map(name => ZArray.open(store.resolve(name)))
        partition.foreach { case (key, multibandTile) =>
          writeData(multibandTile, key, arrays, tileRows, tileCols, cellType, zarrType, timeValues, rowOffset, colOffset, stagedInstants)
          counter.foreach(_.add(1L))
        }
      }
    }
  }

  /**
   * Assembles GeoTrellis tiles into outer Zarr shards and writes each `(band, block)` once from a single task.
   *
   * Uses `repartitionAndSortWithinPartitions` keyed by `(bandIdx, blockTKey, blockY, blockX)` (where `blockTKey` is
   * the temporal shard index in direct mode or the epoch millisecond in staged mode) so each task streams slices
   * directly into one shard buffer at a time without materialising all bands or all tiles of a shard in memory.
   */
  private def writeAssembledBlocks[K](
    rdd: RDD[(K, MultibandTile)],
    path: String,
    bandNames: Array[String],
    rows: Int,
    cols: Int,
    tileRows: Int,
    tileCols: Int,
    shape: Array[Int],
    outerChunkShape: Array[Int],
    blockT: Int,
    blockY: Int,
    blockX: Int,
    hasTemp: Boolean,
    cellType: CellType,
    zarrType: String,
    fillValue: Option[Number],
    timeValues: Map[Long, Int],
    pixelRowOffset: Int,
    pixelColOffset: Int,
    clipY0: Int,
    clipX0: Int,
    clipY1: Int,
    clipX1: Int,
    spatialBlockCount: Long,
    counter: Option[LongAccumulator],
    stagedInstants: Option[InstantSetAccumulator] = None
  ): Unit = {
    val expectedBandCount = bandNames.length
    val blockElementCount = blockT * blockY * blockX

    val numBlocksT = if (hasTemp) math.max(1, (shape(0) + blockT - 1) / blockT) else 1
    val maxPartitions = math.max(rdd.getNumPartitions, rdd.sparkContext.defaultParallelism)
    val numPartitions =
      if (stagedInstants.isDefined) maxPartitions
      else {
        val totalBandBlocks = math.max(1L, expectedBandCount.toLong * numBlocksT * spatialBlockCount)
        math.min(totalBandBlocks, maxPartitions.toLong).toInt
      }

    val slices = rdd.flatMap { case (key, multibandTile) =>
      val (spatialKey, blockTKey, dstT) = key match {
        case spatial: SpatialKey => (spatial, 0L, 0)
        case spaceTime: SpaceTimeKey =>
          stagedInstants match {
            case Some(acc) =>
              val instant = spaceTime.temporalKey.instant
              acc.add(instant)
              (spaceTime.spatialKey, instant, 0)
            case None =>
              val timeIndex = lookupTimeIndex(spaceTime.temporalKey.instant, timeValues)
              val bt = timeIndex / blockT
              (spaceTime.spatialKey, bt.toLong, timeIndex - bt * blockT)
          }
        case other => throw new IllegalArgumentException(s"save_result zarr: unsupported key type ${other.getClass}")
      }
      val bandCount = multibandTile.bandCount
      if (bandCount != expectedBandCount) {
        throw new Exception(s"save_result zarr: the expected number of band is $expectedBandCount, but was $bandCount")
      }
      val tileY0 = spatialKey.row * tileRows + pixelRowOffset
      val tileX0 = spatialKey.col * tileCols + pixelColOffset
      val activeY0 = math.max(clipY0, tileY0)
      val activeX0 = math.max(clipX0, tileX0)
      val activeY1 = math.min(clipY1, tileY0 + tileRows)
      val activeX1 = math.min(clipX1, tileX0 + tileCols)

      if (activeY0 >= activeY1 || activeX0 >= activeX1) {
        Iterator.empty
      } else {
        counter.foreach(_.add(1L))
        val firstBy = activeY0 / blockY
        val lastBy = (activeY1 - 1) / blockY
        val firstBx = activeX0 / blockX
        val lastBx = (activeX1 - 1) / blockX

        val out = new scala.collection.mutable.ArrayBuffer[((Int, Long, Int, Int), TileSlice)](
          bandCount * (lastBy - firstBy + 1) * (lastBx - firstBx + 1)
        )
        var b = 0
        while (b < bandCount) {
          val band = multibandTile.band(b)
          if (band.cols != tileCols || band.rows != tileRows) {
            throw new Exception(s"save_result zarr: expected tile size ${tileCols}x$tileRows, but was ${band.cols}x${band.rows}")
          }
          val converted = if (band.cellType == cellType) band else band.convert(cellType)
          var by = firstBy
          while (by <= lastBy) {
            val yStart = math.max(activeY0, by * blockY)
            val yEnd = math.min(activeY1, (by + 1) * blockY)
            val srcRowOff = yStart - tileY0
            val dstRowOff = yStart - by * blockY
            val copyRows = yEnd - yStart
            var bx = firstBx
            while (bx <= lastBx) {
              val xStart = math.max(activeX0, bx * blockX)
              val xEnd = math.min(activeX1, (bx + 1) * blockX)
              val srcColOff = xStart - tileX0
              val dstColOff = xStart - bx * blockX
              val copyCols = xEnd - xStart
              val subTile =
                if (srcRowOff == 0 && srcColOff == 0 && copyRows == tileRows && copyCols == tileCols) converted
                else converted.crop(srcColOff, srcRowOff, srcColOff + copyCols - 1, srcRowOff + copyRows - 1)
              val data = toRawArray(subTile, zarrType)
              out += (((b, blockTKey, by, bx), TileSlice(dstT, dstRowOff, dstColOff, copyRows, copyCols, data)))
              bx += 1
            }
            by += 1
          }
          b += 1
        }
        out.iterator
      }
    }

    slices
      .repartitionAndSortWithinPartitions(new HashPartitioner(numPartitions))
      .foreachPartition { iter =>
        if (iter.hasNext) {
          val store = openStore(path)
          val arrays = new Array[ZArray](bandNames.length)
          val ma2Type = zarrDataType(zarrType).getMA2DataType

          def getArray(bandIdx: Int): ZArray = {
            var arr = arrays(bandIdx)
            if (arr == null) {
              arr = ZArray.open(store.resolve(bandNames(bandIdx)))
              arrays(bandIdx) = arr
            }
            arr
          }

          var currentKey: (Int, Long, Int, Int) = null
          var currentBuf: AnyRef = null

          def flushCurrent(): Unit = {
            if (currentKey != null) {
              val (b, bt, by, bx) = currentKey
              val blockCoords: Array[Long] =
                if (hasTemp) Array(bt, by.toLong, bx.toLong)
                else Array(by.toLong, bx.toLong)
              val ucarArr = ucar.ma2.Array.factory(ma2Type, outerChunkShape, currentBuf)
              getArray(b).writeChunk(blockCoords, ucarArr)
            }
          }

          while (iter.hasNext) {
            val (key, slice) = iter.next()
            if (key != currentKey) {
              flushCurrent()
              currentKey = key
              currentBuf = allocateFilledBuffer(zarrType, blockElementCount, fillValue)
            }
            copySliceIntoBuffer(slice, currentBuf, blockY, blockX)
          }
          flushCurrent()
        }
      }
  }

  private def writeData[K](multibandTile: MultibandTile, key: K, arrays: Array[ZArray],
                           tileRows: Int, tileCols: Int,
                           cellType: CellType, zarrType: String,
                           timeValues: Map[Long, Int],
                           rowOffset: Int = 0, colOffset: Int = 0,
                           stagedInstants: Option[InstantSetAccumulator] = None): Unit = {
    val (spatialKey, timeCoord: Option[Long]) = key match {
      case spatial: SpatialKey => (spatial, None)
      case spaceTime: SpaceTimeKey =>
        stagedInstants match {
          case Some(acc) =>
            val instant = spaceTime.temporalKey.instant
            acc.add(instant)
            (spaceTime.spatialKey, Some(instant))
          case None =>
            (spaceTime.spatialKey, Some(lookupTimeIndex(spaceTime.temporalKey.instant, timeValues).toLong))
        }
      case other => throw new IllegalArgumentException(s"save_result zarr: unsupported key type ${other.getClass}")
    }
    val bandCount = multibandTile.bandCount
    if (bandCount != arrays.length) {
      throw new Exception(s"save_result zarr: the expected number of band is ${arrays.length}, but was $bandCount")
    }
    // Each tile is exactly one shard; edge shards may extend beyond the array shape, as allowed by Zarr.
    val chunkCoords: Array[Long] = (timeCoord.toSeq ++ Seq((spatialKey.row + rowOffset).toLong, (spatialKey.col + colOffset).toLong)).toArray
    val shape: Array[Int] = (timeCoord.map(_ => 1).toSeq ++ Seq(tileRows, tileCols)).toArray

    (0 until bandCount).foreach { b =>
      val band = multibandTile.band(b)
      if (band.cols != tileCols || band.rows != tileRows) {
        throw new Exception(s"save_result zarr: expected tile size ${tileCols}x$tileRows, but was ${band.cols}x${band.rows}")
      }
      val converted = if (band.cellType == cellType) band else band.convert(cellType)
      // Shards that only contain the fill value are not written.
      arrays(b).writeChunk(chunkCoords, toUcarArray(converted, zarrType, shape))
    }
  }
  private def getGroupName(path: String): String = {
    val last = normalizePath(path).split("/").last
    if (last.endsWith(".zarr")) last.dropRight(5) else last
  }

  private def checkBandNames(bandNames: Array[String]): Unit = {
    for (bandName <- bandNames) {
      if (bandName == "Undefined") throw new IllegalArgumentException("save_result zarr: Band names are not defined")
      if (bandName == "") throw new IllegalArgumentException("save_result zarr: Band names cannot be empty")
      for (character <- bandName) {
        if (!(character.isLetterOrDigit || character == '-' || character == '_'))
          throw new IllegalArgumentException(s"save_result zarr: Band names can only contain a-z, A-Z, 0-9, - or _, but had character $character")
      }
    }
  }
}
