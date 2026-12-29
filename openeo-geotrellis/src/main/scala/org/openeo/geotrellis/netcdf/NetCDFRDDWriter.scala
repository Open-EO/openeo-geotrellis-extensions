package org.openeo.geotrellis.netcdf

import geotrellis.layer.TileLayerMetadata.toLayoutDefinition
import geotrellis.layer._
import geotrellis.proj4.CRS
import geotrellis.raster
import geotrellis.raster._
import geotrellis.spark.MultibandTileLayerRDD
import geotrellis.spark.store.hadoop.KeyPartitioner
import geotrellis.store.s3.AmazonS3URI
import geotrellis.util._
import geotrellis.vector._
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import org.apache.spark.{SparkContext, TaskContext}
import org.openeo.geotrellis.GeneralUtils.{Stats, cellTypeUnion, combineStats, computeStatsTile, convertStatsToMap, fixBboxLargerThanWorld, safeConvert}
import org.openeo.geotrellis.creo.CreoS3Utils
import org.openeo.geotrellis.OutputPreprocessing.{pixelCenterCoordinates, preProcess, safeBitCellType}
import org.openeo.geotrellis.stac.{Asset, Item, MediaType, formatDate}
import org.openeo.geotrellis.{OpenEOProcesses, ProjectedPolygons, TemporalResolution}
import org.openeo.geotrelliscommon.ByKeyPartitioner
import org.slf4j.LoggerFactory
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.model.PutObjectRequest
import ucar.ma2.{ArrayDouble, ArrayInt, DataType, InvalidRangeException}
import ucar.nc2.write.Nc4ChunkingDefault
import ucar.nc2.{Attribute, Dimension, NetcdfFileWriter, Variable}

import java.io.IOException
import java.nio.file.{Files, Path, Paths}
import java.time.format.DateTimeFormatter
import java.time.{Duration, ZoneOffset, ZonedDateTime}
import java.util
import java.util.{ArrayList, Collections, UUID}
import scala.annotation.nowarn
import scala.jdk.CollectionConverters._
import scala.language.postfixOps
import scala.reflect.ClassTag


object NetCDFRDDWriter {

  val logger = LoggerFactory.getLogger(NetCDFRDDWriter.getClass)

  val fixedTimeOffset = ZonedDateTime.parse("1990-01-01T00:00:00Z")
  val LON = "lon"
  val LAT = "lat"
  val X = "x"
  val Y = "y"
  val TIME = "t"
  val secondsPerDay = 86400L

  class OpenEOChunking(deflateLevel:Int) extends Nc4ChunkingDefault(deflateLevel,false) {

    override def computeChunking(v: Variable): Array[Long] = {
      val attributeBasedChunking = super.computeChunkingFromAttribute(v)
      if(attributeBasedChunking!=null)
        super.convertToLong(attributeBasedChunking)
        else{
        super.computeChunking(v)
      }

    }
  }

  case class ContextSeq[K, V, M](tiles: Iterable[(K, V)], metadata: LayoutDefinition) extends Seq[(K, V)] with Metadata[LayoutDefinition] {
    override def length: Int = tiles.size

    override def apply(idx: Int): (K, V) = tiles.toSeq(idx)

    override def iterator: Iterator[(K, V)] = tiles.iterator
  }

  def writeRasters(rdd:Object,path:String,options:NetCDFOptions): java.util.List[Item] = {

    rdd match {
      case rdd1 if rdd.asInstanceOf[MultibandTileLayerRDD[SpatialKey]].metadata.bounds.get.maxKey.isInstanceOf[SpatialKey] =>
        saveSingleNetCDFGeneric(rdd1.asInstanceOf[MultibandTileLayerRDD[SpatialKey]], path, options)
      case rdd2 if rdd.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]].metadata.bounds.get.maxKey.isInstanceOf[SpaceTimeKey]  =>
        saveSingleNetCDFGeneric(rdd2.asInstanceOf[MultibandTileLayerRDD[SpaceTimeKey]], path, options)
      case _ => throw new IllegalArgumentException("Unsupported rdd type to write to netCDF: ${rdd}")
    }

  }

  def saveSingleNetCDFSpatial(rdd: MultibandTileLayerRDD[SpatialKey],
                               path: String,
                               options:NetCDFOptions,
                             ): java.util.List[Item] = {
    saveSingleNetCDFGeneric(rdd, path, options.bandNames.get,options.dimensionNames.orNull,options.attributes.orNull,options.bandsMetadata.orNull, options.zLevel, options.addBandStatistics, options.cropBounds, options.retainNoDataTiles, options.temporalExtent)
  }

  def saveSingleNetCDF(rdd: MultibandTileLayerRDD[SpaceTimeKey],
                       path: String,
                       options:NetCDFOptions,
                      ): java.util.List[Item] = {
    saveSingleNetCDFGeneric(rdd, path, options.bandNames.get,options.dimensionNames.orNull,options.attributes.orNull,options.bandsMetadata.orNull,options.zLevel, options.addBandStatistics, options.cropBounds, options.retainNoDataTiles, options.temporalExtent)
  }

  def saveSingleNetCDFGeneric[K: SpatialComponent: Boundable : ClassTag](rdd: MultibandTileLayerRDD[K], path:String, options:NetCDFOptions): java.util.List[Item] = {
    saveSingleNetCDFGeneric(rdd,path,options.bandNames.orNull,options.dimensionNames.orNull,options.attributes.orNull,options.bandsMetadata.orNull, options.zLevel, options.addBandStatistics, options.cropBounds, options.retainNoDataTiles, options.temporalExtent)
  }

  @nowarn("cat=deprecation")
  def saveSingleNetCDFGeneric[K: SpatialComponent: Boundable : ClassTag](rdd: MultibandTileLayerRDD[K],
                       path: String,
                       bandNames: ArrayList[String],
                       dimensionNames: java.util.Map[String,String],
                       attributes: java.util.Map[String,String],
                       bandsMetadata:java.util.Map[String,java.util.Map[String,String]],
                       zLevel:Int,
                       addBandStatistics: Boolean,
                       cropBounds:Option[Extent]= None,
                       retainNoDataTiles: Boolean = false,
                       temporalExtent: Option[(String, String)] = None,
                      ): java.util.List[Item] = {

    val (gridBounds, extent, preProcessedRdd) = preProcess(rdd, cropBounds, retainNoDataTiles)

    val rasterExtent = RasterExtent(extent = extent, cellSize = preProcessedRdd.metadata.cellSize)

    var netcdfFile: NetcdfFileWriter = null
    val cachedRDD = preProcessedRdd.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      // Materialise the cache and gather all header information in one Spark job.
      val summary = summarize(cachedRDD)
      val cellType = safeBitCellType(summary.cellType)
      val daily = summary.seconds.forall(_ % secondsPerDay == 0)
      val temporalResolution = if (daily) TemporalResolution.days else TemporalResolution.seconds
      def offset(seconds: Long): Int = (if (daily) seconds / secondsPerDay else seconds).toInt
      val dates = summary.seconds.iterator.map(offset).toSet.toVector.sorted
      val dateIndices = dates.iterator.zipWithIndex.toMap

      val forceTempFile = !rdd.context.getConf.get("spark.kubernetes.namespace", "nothing").equals("nothing")
      val intermediatePath =
        if (path.startsWith("s3:/") || forceTempFile) {
          Files.createTempFile(null, null).toString
        }else{
          path
        }
      val bandStatistics = collection.mutable.Map[String,(Double,Double,Double,Double,Int,Int)]() // min, max, sum, sum of the power, valid data count, total data count
      val (netcdfType: DataType, nodata: Option[Number]) = netCdfDataType(cellType)

      val timeDimName = if (dimensionNames != null) dimensionNames.getOrDefault(TIME, TIME) else TIME
      val reservedNames = if (dates.nonEmpty) Set(X, Y, timeDimName, "crs") else Set(X, Y, "crs")
      var resolvedBandNames: Seq[String] = resolveBandVariableNames(bandNames.asScala.toSeq, reservedNames)

      val partitions = cachedRDD.getNumPartitions
      logger.info(s"Writing NetCDF from rdd with ${summary.count} elements and $partitions partitions.")
      for (tuple <- streamTiles(cachedRDD, summary)) {
        val timeDimIndex = tuple._1 match {
          case key: SpaceTimeKey => dateIndices(offset(secondsSinceOrigin(key)))
          case _ => -1
        }

        val multibandTile = tuple._2

        val actualBandNames: util.List[String] =
        if(bandNames.size() < multibandTile.bandCount){
          logger.error(s"Your cube metadata has these band names ${bandNames.toArray.mkString(",")} but we got data from your cube with more bands: ${multibandTile.bandCount}. You can fix band metadata using rename_labels.")
          val unknowns: util.List[String] = (bandNames.size() until multibandTile.bandCount toList).map(i => f"unkown_band_$i").asJava
          bandNames.addAll(unknowns)
          bandNames
        }else if(bandNames.size() < multibandTile.bandCount){
          logger.error(s"Your cube metadata has these band names ${bandNames.toArray.mkString(",")} but we got data from your cube with fewer bands: ${multibandTile.bandCount}. You can fix band metadata using rename_labels.")
          bandNames.subList(0,multibandTile.bandCount)
        }else{
          bandNames
        }


        if(netcdfFile == null){
          resolvedBandNames = resolveBandVariableNames(actualBandNames.asScala.toSeq, reservedNames)
          netcdfFile = setupNetCDF(intermediatePath, rasterExtent, null, actualBandNames, preProcessedRdd.metadata.crs, netcdfType, nodata, dimensionNames, temporalResolution, attributes, bandsMetadata, zLevel, writeTimeDimension = dates.nonEmpty)
        }


        val gridExtent = rasterExtent.gridBoundsFor(tuple._1.getComponent[SpatialKey].extent(preProcessedRdd.metadata))
        for (bandIndex <- actualBandNames.asScala.indices) {

          if(bandIndex < multibandTile.bandCount){
            //gridBoundsFor considers the south/east border as _exclusive_ which means a row of pixels can get dropped
            if(gridExtent.colMax >= rasterExtent.cols || gridExtent.rowMax >= rasterExtent.rows){
              logger.warn("Can not write tile beyond raster bounds: " + gridExtent)
            }else{
              val origin: Array[Int] = if(timeDimIndex>=0){
                scala.Array(timeDimIndex.toInt, gridExtent.rowMin.toInt, gridExtent.colMin.toInt)
              }else{
                scala.Array( gridExtent.rowMin.toInt, gridExtent.colMin.toInt)
              }
              val variable = resolvedBandNames(bandIndex)

              var tile = multibandTile.band(bandIndex)
              if (tile.cellType != cellType) tile = safeConvert(tile, cellType)

              if(gridExtent.colMin + tile.cols > rasterExtent.cols || gridExtent.rowMin + tile.rows > rasterExtent.rows){
                tile = tile.crop(rasterExtent.cols-gridExtent.colMin,rasterExtent.rows-gridExtent.rowMin,raster.CropOptions(force=true))
                logger.debug(s"Cropping output tile to avoid going out of variable (${variable}) bounds ${gridExtent}.")
              }
              if (addBandStatistics) bandsStatistics(tile, bandStatistics, variable)
              try{
                writeTile(variable, origin, tile, netcdfType, netcdfFile)
              } catch {
                case e: IOException =>
                  val shapeStr = Option(netcdfFile.findVariable(variable)).map(_.getShape.mkString("Array(", ", ", ")")).getOrElse("unknown")
                  logger.error("Failed to write subtile: " + gridExtent + " to variable: " + variable + " with shape: " + shapeStr, e)
              }
            }
          }
        }
      }
      val zonedDates: Array[ZonedDateTime] = {
        if(dates.isEmpty) null
        else {
          dates.map { offset =>
            temporalResolution match {
              case TemporalResolution.days => fixedTimeOffset.plusDays(offset.toLong)
              case TemporalResolution.seconds => fixedTimeOffset.plusSeconds(offset.toLong)
            }
          }.toArray
        }
      }
      val bandsStatsisticsMap = bandStatistics.map { case (name, stats) => name -> convertStatsToMap(stats) }

      if(dates.nonEmpty) {
        writeTime(timeDimName, netcdfFile, dates)
      }

      if(netcdfFile!=null) {
        // Flush once at close, so the NetCDF library can buffer partial chunks across tiles.
        val completed = netcdfFile
        netcdfFile = null
        completed.close()
      }else{
        logger.error(s"No netCDF written to ${path}, the datacube was empty.")
      }
      val finalPath =
        if (path.startsWith("s3:/")) {
          // TODO: Change spark-jobs-staging-disabled back to spark-jobs-staging
          if(rdd.context.getConf.get("spark.kubernetes.namespace","nothing").equals("spark-jobs-staging-disabled")) {
            CreoS3Utils.uploadToS3LargeFile(Paths.get(intermediatePath), path.replaceFirst("s3:/(?!/)", "s3://"))
          }else{
            uploadToS3(path, intermediatePath)
          }
        }else if(forceTempFile) {
          Files.move(Paths.get(intermediatePath),Paths.get(path),java.nio.file.StandardCopyOption.REPLACE_EXISTING)
          path
        }
        else{
          path
        }

      val croppedBbox = fixBboxLargerThanWorld(cropBounds.getOrElse(extent), rdd.metadata.crs)
      val (startDatetime, endDatetime) =
        if (zonedDates != null) (formatDate(zonedDates.head), formatDate(zonedDates.last))
        else temporalExtent.getOrElse((null, null))
      val asset = Asset(finalPath, cellType, MediaType.NetCDF, resolvedBandNames, bandsStatsisticsMap,
        shape = Array(gridBounds.height, gridBounds.width))
      val item = Item(id = UUID.randomUUID().toString, projectedExtent = ProjectedExtent(croppedBbox, rdd.metadata.crs), datetime = null,
        assets = Collections.singletonMap("openEO", asset),
        startDatetime = startDatetime, endDatetime = endDatetime)

      Collections.singletonList(item)
    } finally {
      try {
        if (netcdfFile != null) netcdfFile.close()
      } finally cachedRDD.unpersist(blocking = false)
    }
  }

  private case class Header(count: Long, cellType: CellType, seconds: Set[Long],
                            largestPartitionBytes: Long, nonEmptyPartitions: Vector[Int])

  // Like toLocalIterator, but fetch small cached partitions together, in partition order.
  // Limit each job to 8 MiB of estimated pixels or a single larger partition.
  private def streamTiles[K](rdd: RDD[(K, MultibandTile)], summary: Header): Iterator[(K, MultibandTile)] = {
    val resultLimit = rdd.context.getConf.getSizeAsBytes("spark.driver.maxResultSize", "1g")
    val budget = 8L * 1024 * 1024
    val available = if (resultLimit == 0) budget else math.min(budget, resultLimit / 2)
    if (summary.largestPartitionBytes > available && summary.count >= 8 && summary.count < 4L * rdd.getNumPartitions) {
      // Retain the previous four-tiles-per-partition shuffle for sparse, oversized
      // partitions. Fetching one such partition intact could exceed the driver limit.
      rdd.repartition((summary.count / 4).toInt).toLocalIterator
    } else {
      val batchSize = (available / math.max(1L, summary.largestPartitionBytes)).max(1L).min(32L).toInt
      // Empty partitions need no second job. A fold can finish out of order.
      summary.nonEmptyPartitions.sorted.iterator.grouped(batchSize).flatMap { batch =>
        rdd.context.runJob(rdd, (tiles: Iterator[(K, MultibandTile)]) => tiles.toArray, batch).iterator.flatten
      }
    }
  }

  private def secondsSinceOrigin(key: SpaceTimeKey): Long =
    Math.floorDiv(key.instant, 1000L) - fixedTimeOffset.toEpochSecond

  private def summarize[K](rdd: RDD[(K, MultibandTile)]): Header = {
    rdd.mapPartitionsWithIndex { (index, tiles) =>
      var count = 0L
      var bytes = 0L
      var cellType: CellType = BitCellType
      val seconds = collection.mutable.Set.empty[Long]
      tiles.foreach { case (key, tile) =>
        count += 1
        bytes += tile.cols.toLong * tile.rows * tile.bandCount * math.max(1, tile.cellType.bytes)
        cellType = cellTypeUnion(cellType, tile.cellType)
        key match {
          case timeKey: SpaceTimeKey => seconds += secondsSinceOrigin(timeKey)
          case _ =>
        }
      }
      if (count == 0) Iterator.empty
      else Iterator.single(Header(count, cellType, seconds.toSet, bytes, Vector(index)))
    }.fold(Header(0L, BitCellType, Set.empty, 0L, Vector.empty)) { (left, right) =>
      Header(left.count + right.count, cellTypeUnion(left.cellType, right.cellType), left.seconds ++ right.seconds,
        math.max(left.largestPartitionBytes, right.largestPartitionBytes), left.nonEmptyPartitions ++ right.nonEmptyPartitions)
    }
  }

  @nowarn("cat=deprecation")
  private def writeTile(variable: String, origin: Array[Int], tile: Tile, netcdfType: DataType, netcdfFile: NetcdfFileWriter) = {
    // assumes tile is already converted to cellType/netcdfType
    val cols = tile.cols
    val rows = tile.rows

    val geotrellisArrayTile = tile.toArrayTile()

    val shape = if(origin.length==3) scala.Array[Int](1, rows, cols) else scala.Array[Int]( rows, cols)
    val bandArray =
      geotrellisArrayTile match {
        case t: BitArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: ByteArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: UByteArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: ShortArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: UShortArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: IntArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: FloatArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
        case t: DoubleArrayTile => ucar.ma2.Array.factory(netcdfType, shape, t.array)
      }

    val ncVar = netcdfFile.findVariable(variable)
    if (ncVar == null) {
      throw new IllegalArgumentException(s"NetCDF variable '$variable' not found when writing tile.")
    }
    netcdfFile.write(ncVar, origin, bandArray)
  }

  def saveSamples(rdd: MultibandTileLayerRDD[SpaceTimeKey],
                  path: String,
                  polygons:ProjectedPolygons,
                  sampleNames: ArrayList[String],
                  options:NetCDFOptions,
                  filenamePrefix: Option[String],
                 ): java.util.List[Item] = {
    if (options.bandNames.isEmpty) logger.error("Couldn't find bandNames in options. It cannot be empty")
    val reprojected = ProjectedPolygons.reproject(polygons,rdd.metadata.crs)
    val features = sampleNames.asScala.toSeq.zip(reprojected.polygons)
    logger.info(s"Using metadata: ${rdd.metadata}.")
    logger.info(s"Using features: ${features}.")
    groupByFeatureAndWriteToNetCDF(rdd, features, path, options.bandNames.get, options.dimensionNames.orNull, options.attributes.orNull, options.bandsMetadata.orNull, options.addBandStatistics, filenamePrefix, options.retainNoDataTiles)
  }

  def saveSamplesSpatial(rdd: MultibandTileLayerRDD[SpatialKey],
                         path: String,
                         polygons:ProjectedPolygons,
                         sampleNames: ArrayList[String],
                         options:NetCDFOptions,
                         filenamePrefix: Option[String],
                        ): java.util.List[Item] = {
    if (options.bandNames.isEmpty) logger.error("Couldn't find bandNames in options. It cannot be empty")
    val reprojected = ProjectedPolygons.reproject(polygons,rdd.metadata.crs)
    val features = sampleNames.asScala.toList.zip(reprojected.polygons.map(_.extent))
    groupByFeatureAndWriteToNetCDFSpatial(rdd, features, path, options.bandNames.get, options.dimensionNames.orNull, options.attributes.orNull, options.bandsMetadata.orNull, options.addBandStatistics, filenamePrefix, options.temporalExtent)
  }

  private def groupByFeatureAndWriteToNetCDF(rdd: MultibandTileLayerRDD[SpaceTimeKey], features: Seq[(String, Geometry)],
                                           path:String,bandNames: ArrayList[String],
                                           dimensionNames: java.util.Map[String,String],
                                           attributes: java.util.Map[String,String],
                                           bandsMetadata: java.util.Map[String,java.util.Map[String,String]],
                                           addBandsStatistics: Boolean,
                                           filenamePrefix: Option[String] = None,
                                           retainNoDataTiles: Boolean = false,
                                           ): java.util.List[Item] = {
    val featuresBC: Broadcast[Seq[(String, Geometry)]] = SparkContext.getOrCreate().broadcast(features)

    val crs = rdd.metadata.crs
    val groupedBySample = stitchRDDBySample(rdd, featuresBC, retainNoDataTiles)
    //doing a count triggers full job execution, and there's already logging in previous block
    //logger.info(s"Writing ${groupedBySample.keys.count()} samples to disk.")
    groupedBySample.map { case (name, tiles: Iterable[(Long, Raster[MultibandTile], Extent)]) =>
        val outputAsPath: Path = getSamplePath(name, path, filenamePrefix)

        // Sort by date before writing.
        val sorted = tiles.toSeq.sortBy { case (instant, _, _) => instant }
        val dates = sorted.map { case (instant, _, _) => ZonedDateTime.ofInstant(instant, ZoneOffset.UTC) }
        logger.info(s"Writing $name with dates $dates.")

        val rasters = sorted.map(_._2)
        val timeDimName = if (dimensionNames != null) dimensionNames.getOrDefault(TIME, TIME) else TIME
        val resolvedBandNames = resolveBandVariableNames(bandNames.asScala.toSeq, Set(X, Y, timeDimName, "crs"))
        val bandStatistics = statisticsFromRaster(rasters, resolvedBandNames, addBandsStatistics)

        val cellType = safeBitCellType(rdd.metadata.cellType)

        val assetPath = try{
          writeToDisk(sorted.map(_._2), dates, outputAsPath.toString, bandNames, crs, dimensionNames, attributes, bandsMetadata, cellType)
        }catch {
          case t: IOException => {
            if(TaskContext.get().attemptNumber()<2){
              logger.warn(s"save_result netCDF: Failed to write sample: $name error: ${t.getMessage}", t)
              throw t
            }else{
              handleSampleWriteError(t, name, outputAsPath)
            }
          }
          case t: Throwable =>
            logger.error(s"save_result netCDF: Failed to write sample: $name error: ${t.getMessage}", t)
            throw t

        }

        val asset = Asset(assetPath, cellType, MediaType.NetCDF, resolvedBandNames, bandStatistics,
          Array(rasters.head.rows, rasters.head.cols))
        val (_, _, firstExtent) = tiles.head
        val croppedBbox = fixBboxLargerThanWorld(firstExtent, crs)
        Item(id = UUID.randomUUID().toString, datetime = null , projectedExtent = ProjectedExtent(croppedBbox, crs),
          assets = Collections.singletonMap("openEO", asset),
          startDatetime = formatDate(dates.head), endDatetime = formatDate(dates.last))
      }.collect()
      .toList.asJava
  }

  private def stitchRDDBySample(rdd: MultibandTileLayerRDD[SpaceTimeKey], featuresBC: Broadcast[Seq[(String, Geometry)]], retainNoDataTiles: Boolean)  = {
    val layout = rdd.metadata.layout
    val crs = rdd.metadata.crs
    val sampleNames = featuresBC.value.map { case (sampleName, _) => sampleName }
    logger.info(s"Grouping result by ${featuresBC.value.size} features to write netCDFs.")
    val filtered =
      if (retainNoDataTiles) rdd
      else new OpenEOProcesses().filterEmptyTile(rdd)
    //the logging below is rather expensive
    //logger.info(s"Filtered out ${rdd.count() - filtered.count()} empty tiles. ${rdd.count()} -> ${filtered.count()}")
    val groupedByInstant = filtered.flatMap {
      case (key, tile) => featuresBC.value.filter { case (_, geometry) =>
        layout.mapTransform.keysForGeometry(geometry) contains key.spatialKey
      }.map { case (sampleName, geometry) =>
        val keyExtent = layout.mapTransform.keyToExtent(key.spatialKey)
        val sample = tile.mask(keyExtent, geometry)
        ((sampleName, key.instant), ((key.spatialKey, sample),geometry.extent))
      }
    }.groupByKey()
    val stitchedByInstant = groupedByInstant.map { case (sampleKey, tilesWithExtent) =>
      val tiles: Iterable[(SpatialKey, MultibandTile)] = tilesWithExtent.map { case (tileEntry, _) => tileEntry }
      val (_, extent) = tilesWithExtent.head
      val raster = stitchAndCropTiles(tiles, ProjectedExtent(extent, crs), layout)

      (sampleKey, raster, extent)
    }
    val keyedBySample = stitchedByInstant.map { case ((sampleName, instant), raster, extent) => (sampleName, (instant, raster, extent)) }
    val groupedBySample = keyedBySample.groupByKey(new ByKeyPartitioner(sampleNames.toArray))
    groupedBySample
  }

  private def groupRDDBySample[K: SpatialComponent: Boundable: ClassTag](rdd: MultibandTileLayerRDD[K],featuresBC: Broadcast[List[(String, Extent)]]) = {
    val layout = rdd.metadata.layout
    val crs = rdd.metadata.crs
    val keys = featuresBC.value.map(_._1)
    logger.info(s"Grouping result by ${featuresBC.value.size} features to write netCDFs.")
    rdd.flatMap {
      case (key, tile) => featuresBC.value.filter { case (_, extent) =>
        val tileBounds = layout.mapTransform(extent)

        if (KeyBounds(tileBounds).includes(key.getComponent[SpatialKey])) true else false
      }.map { case (name, extent) =>
        (name, (extent,(key, tile)))
      }
    }.groupByKey(new KeyPartitioner(keys.toArray)).map {
      case (name, tiles) => {
        val extent = tiles.head._1
        ((name, ProjectedExtent(extent,crs)),tiles.map(_._2))
      }
    }
  }

  private def stitchAndCropTiles(tilesForDate: Iterable[(SpatialKey, MultibandTile)], cropExtent: ProjectedExtent, layout: LayoutDefinition) = {
    val raster: Raster[MultibandTile] = ContextSeq(tilesForDate, layout).stitch()
    val re: RasterExtent = raster.rasterExtent
    val alignedExtent = org.openeo.geotrellis.GeneralUtils.createAlignedGridExtent(re, cropExtent.extent).extent
    val sample = raster.crop(alignedExtent)
    sample
  }

  private def groupByFeatureAndWriteToNetCDFSpatial(rdd: MultibandTileLayerRDD[SpatialKey], features: List[(String, Extent)],
                                           path:String, bandNames: ArrayList[String],
                                           dimensionNames: java.util.Map[String,String],
                                           attributes: java.util.Map[String,String],
                                           bandsMetadata: java.util.Map[String,java.util.Map[String,String]],
                                           addBandsStatistics: Boolean,
                                           filenamePrefix: Option[String],
                                           temporalExtent: Option[(String, String)],
                                           ): java.util.List[Item] = {
    val featuresBC: Broadcast[List[(String, Extent)]] = SparkContext.getOrCreate().broadcast(features)
    val layout = rdd.metadata.layout
    val crs = rdd.metadata.crs

    groupRDDBySample(rdd, featuresBC)
      .map { case ((name, extent), tiles) =>
        val outputAsPath: Path = getSamplePath(name, path, filenamePrefix)
        val sample: Raster[MultibandTile] = stitchAndCropTiles(tiles, extent, layout)
        val rasters = Seq(sample)

        val resolvedBandNames = resolveBandVariableNames(bandNames.asScala.toSeq, Set(X, Y, "crs"))
        val bandStatistics = statisticsFromRaster(rasters, resolvedBandNames, addBandsStatistics)
        val cellType = safeBitCellType(rdd.metadata.cellType)

        val assetPath = try {
          writeToDisk(rasters, dates = null, outputAsPath.toString, bandNames, crs, dimensionNames, attributes, bandsMetadata, cellType)
        } catch {
          case e: IOException => handleSampleWriteError(e, name, outputAsPath)
        }
        val asset = Asset(assetPath, cellType, MediaType.NetCDF, resolvedBandNames, bandStatistics,
          Array(rasters.head.rows, rasters.head.cols))
        val bbox = fixBboxLargerThanWorld(extent.extent, crs)
        Item(id = UUID.randomUUID().toString, datetime = null, projectedExtent = ProjectedExtent(bbox, crs),
          assets = Collections.singletonMap("openEO", asset),
          startDatetime = temporalExtent.map(_._1).orNull, endDatetime = temporalExtent.map(_._2).orNull)
      }.collect()
      .toList.asJava
  }

  private def handleSampleWriteError(t: IOException, sampleName: String, outputAsPath: Path): String = {
    logger.error(s"save_result netCDF: Failed to write sample: $sampleName error: ${t.getMessage}", t)
    val theFile = outputAsPath.toFile
    if (theFile.exists()) {
      val failedPath = outputAsPath.resolveSibling(outputAsPath.getFileName().toString + "_FAILED")
      Files.move(outputAsPath, failedPath)
      failedPath.toString
    } else {
      outputAsPath.toString
    }
  }

  private def getSamplePath(sampleName: String, outputDirectory: String, filenamePrefix: Option[String]) = {
    val filename = s"${filenamePrefix.getOrElse("openEO")}_${sampleName}.nc"
    val outputAsPath = Paths.get(outputDirectory).resolve(filename)
    outputAsPath
  }

  @nowarn("cat=deprecation")
  def writeToDisk(rasters: Seq[Raster[MultibandTile]], dates:Seq[ZonedDateTime], path:String,
                  bandNames: ArrayList[String],
                  crs:CRS, dimensionNames: java.util.Map[String,String],
                  attributes: java.util.Map[String,String],
                  bandsMetadata: java.util.Map[String,java.util.Map[String,String]],
                  cellType: CellType): String = {
    val areas = rasters.map(raster => raster.extent.area)
    logger.info(s"Writing ${rasters.size} rasters to disk. Areas: ${areas.mkString(",")}")
    val maxExtent:Extent = rasters.map(_._2).reduce((a, b) => a.union(b).extent)
    logger.info(s"Cropping rasters to max extent: $maxExtent")
    val equalRasters = rasters.map(raster =>
      if (raster.extent != maxExtent) raster.crop(maxExtent, CropOptions(clamp = false, force = true)) else raster
    )
    var aRaster = equalRasters.head
    if (aRaster.tile.cols == 0 || aRaster.tile.rows == 0) {
      logger.warn("At least one of the rasters in writeToDisk has 0 cols or rows. Trying to find a valid raster.")
      val aRasterOption = equalRasters.find(raster => raster.tile.cols > 0 && raster.tile.rows > 0)
      if (aRasterOption.isEmpty) {
        throw new IllegalArgumentException("No valid raster data found.")
      }
      aRaster = aRasterOption.get
    }
    val rasterExtent: RasterExtent = aRaster.rasterExtent
    val (netcdfType: DataType, nodata: Option[Number]) = netCdfDataType(cellType)

    val intermediatePath =
    if (path.startsWith("s3:/")) {
      Files.createTempFile(null, null).toString
    }else{
      path
    }

    val temporalResolution = if (dates == null) TemporalResolution.undefined else if (!dates.exists {
      time =>
        // true if not exactly n days:
        Duration.between(fixedTimeOffset, time).getSeconds % secondsPerDay != 0
    }) TemporalResolution.days else TemporalResolution.seconds

    val timeDimName = if (dimensionNames != null) dimensionNames.getOrDefault(TIME, TIME) else TIME
    val reservedNames = if (dates != null) Set(X, Y, timeDimName, "crs") else Set(X, Y, "crs")
    val resolvedBandNames = resolveBandVariableNames(bandNames.asScala.toSeq, reservedNames)

    val netcdfFile: NetcdfFileWriter = setupNetCDF(intermediatePath, rasterExtent, dates, bandNames, crs, netcdfType, nodata, dimensionNames, temporalResolution, attributes, bandsMetadata, writeTimeDimension = dates != null)
    try{

      for (bandIndex <- resolvedBandNames.indices) {
        for (i <- equalRasters.indices) {
          writeTile(resolvedBandNames(bandIndex),  if(dates!=null)  scala.Array(i , 0, 0) else scala.Array( 0, 0), equalRasters(i).tile.band(bandIndex).convert(cellType), netcdfType, netcdfFile)
        }
        netcdfFile.flush()
      }
    }finally {
      netcdfFile.close()
    }

    if (path.startsWith("s3:/")) {
      uploadToS3(path, intermediatePath)
    }else{
      path
    }
  }

  private def uploadToS3(objectStoragePath: String, localPath: String):String = {
    val correctS3Path = objectStoragePath.replaceFirst("s3:/(?!/)", "s3://")
    val s3Uri = new AmazonS3URI(correctS3Path)

    val objectRequest = PutObjectRequest.builder
      .bucket(s3Uri.getBucket)
      .key(s3Uri.getKey)
      .build

    CreoS3Utils.getS3Client(s3Uri).putObject(objectRequest, RequestBody.fromFile(Paths.get(localPath)))
    correctS3Path
  }

  @nowarn("cat=deprecation")
  private[netcdf] def setupNetCDF(path: String, rasterExtent: RasterExtent, dates: Seq[ZonedDateTime],
                                  bandNames: util.List[String], crs: CRS, netcdfType: DataType, nodata: Option[Number],
                                  dimensionNames: java.util.Map[String, String],
                                  temporalResolution: TemporalResolution.Value,
                                  attributes: java.util.Map[String, String],
                                  bandsMetadata: java.util.Map[String,java.util.Map[String,String]],
                                  zLevel: Int = 6, writeTimeDimension: Boolean = true) = {

    logger.info(s"Writing netCDF to $path with bands $bandNames, $netcdfType, $nodata, $crs, $rasterExtent, $dimensionNames, attributes $attributes, bands metadata $bandsMetadata, zLevel $zLevel")
    val theChunking = new OpenEOChunking(zLevel)
    val netcdfFile: NetcdfFileWriter = NetcdfFileWriter.createNew(NetcdfFileWriter.Version.netcdf4_classic,path, theChunking)

    import java.util

    netcdfFile.addGlobalAttribute("Conventions", "CF-1.9")
    netcdfFile.addGlobalAttribute("institution", "openEO platform")
    if(attributes != null) {
      for(attr <- attributes.asScala) {
        netcdfFile.addGlobalAttribute(attr._1, attr._2)
      }
    }
    val timeDimName = if(dimensionNames!=null) dimensionNames.getOrDefault(TIME,TIME) else TIME


    val timeDimension = if(writeTimeDimension) netcdfFile.addUnlimitedDimension(timeDimName) else null
    val yDimension = netcdfFile.addDimension(Y, rasterExtent.rows)
    val xDimension = netcdfFile.addDimension(X, rasterExtent.cols)

    val timeDimensions = new util.ArrayList[Dimension]
    timeDimensions.add(timeDimension)
    if(writeTimeDimension) {
      addTimeVariable(netcdfFile, dates, timeDimName, timeDimensions, temporalResolution)
    }


    val xDimensions = new util.ArrayList[Dimension]
    xDimensions.add(xDimension)

    val yDimensions = new util.ArrayList[Dimension]
    yDimensions.add(yDimension)

    val units = crs.proj4jCrs.getProjection.getUnits.name
    if(units == "degree") {
      addNetcdfVariable(netcdfFile, xDimensions, X, DataType.DOUBLE, "longitude", "longitude", "degrees_east", null)
      addNetcdfVariable(netcdfFile, yDimensions, Y, DataType.DOUBLE, "latitude", "latitude", "degrees_north", null)
    }else{

      addNetcdfVariable(netcdfFile, xDimensions, X, DataType.DOUBLE, "projection_x_coordinate", "x coordinate of projection", "m", null)
      addNetcdfVariable(netcdfFile, yDimensions, Y, DataType.DOUBLE, "projection_y_coordinate", "y coordinate of projection", "m", null)
    }




    netcdfFile.addVariable("crs", DataType.CHAR, "")
    val maybeWKT = crs.toWKT()
    if(maybeWKT.isDefined) {
      netcdfFile.addVariableAttribute("crs", "crs_wkt", maybeWKT.get)
      netcdfFile.addVariableAttribute("crs", "spatial_ref", maybeWKT.get) //this one is especially for gdal...
    }
    //netcdfFile.addVariableAttribute("crs","GeoTransform", "some geotransform") // this is what old style gdal puts in there
    //netcdfFile.addVariableAttribute("crs","grid_mapping_name","latitude_longitude")
    //netcdfFile.addVariableAttribute("crs","false_easting",crs.proj4jCrs.getProjection.getFalseEasting)
    //netcdfFile.addVariableAttribute("crs","false_northing",crs.proj4jCrs.getProjection.getFalseNorthing)
    //netcdfFile.addVariableAttribute("crs","earth_radius",crs.proj4jCrs.getProjection.getEquatorRadius)
    //netcdfFile.addVariableAttribute("crs","latitude_of_projection_origin",crs.proj4jCrs.getProjection.getProjectionLatitudeDegrees)
    //netcdfFile.addVariableAttribute("crs","longitude_of_projection_origin",crs.proj4jCrs.getProjection.getProjectionLongitudeDegrees)

    val bandDimension = new util.ArrayList[Dimension]
    if(writeTimeDimension) {
      bandDimension.add(timeDimension)
    }
    bandDimension.add(yDimension)
    bandDimension.add(xDimension)

    val reservedNames = if (writeTimeDimension) Set(X, Y, timeDimName, "crs") else Set(X, Y, "crs")
    val varNames = resolveBandVariableNames(bandNames.asScala.toSeq, reservedNames, logChanges = true)

    for ((bandName, varName) <- bandNames.asScala.zip(varNames)) {
      val variable = addNetcdfVariable(netcdfFile, bandDimension, varName, netcdfType, null, bandName, "", null, Some(nodata.getOrElse(0)), null)
      if (bandsMetadata!=null) addNetcdfBandsMetadata(netcdfFile, variable, bandsMetadata.getOrDefault(bandName, java.util.Collections.emptyMap[String,String]()))
      netcdfFile.addVariableAttribute(variable, new Attribute("grid_mapping", "crs"))
      if(rasterExtent.cols>256 && rasterExtent.rows>256){
        val chunking = new ArrayInt.D1(if(writeTimeDimension) 3 else 2,false)
        if(writeTimeDimension){
          chunking.set(0,1)
          chunking.set(1,256)
          chunking.set(2,256)
        }else{
          chunking.set(0,256)
          chunking.set(1,256)
        }
        netcdfFile.addVariableAttribute(variable, Attribute.builder("_ChunkSizes").setValues(chunking).build())
      }

    }

    //First define all variable and dimensions, then create the netcdf, after creation values can be written to variables
    netcdfFile.create()


    val (xValues, yValues) = pixelCenterCoordinates(rasterExtent.extent, rasterExtent.cellwidth, rasterExtent.cellheight, rasterExtent.cols, rasterExtent.rows)

    //Write values to variable

    if(dates!=null){
      val timeSince = temporalResolution match {
        case TemporalResolution.days => dates.map(Duration.between(fixedTimeOffset, _).toDays.toInt)
        case TemporalResolution.seconds => dates.map(Duration.between(fixedTimeOffset, _).getSeconds.toInt)
      }
      writeTime(timeDimName, netcdfFile, timeSince)
    }
    write1DValues(netcdfFile, xValues, X)
    write1DValues(netcdfFile, yValues, Y)
    netcdfFile
  }

  @nowarn("cat=deprecation")
  private def addTimeVariable(netcdfFile: NetcdfFileWriter, dates: Seq[ZonedDateTime], timeDimName: String, timeDimensions: util.ArrayList[Dimension], temporalResolution: TemporalResolution.Value): Unit = {
    val units = temporalResolution match {
      case TemporalResolution.days => "days since " + DateTimeFormatter.ofPattern("YYYY-MM-dd").format(fixedTimeOffset)
      case TemporalResolution.seconds => "seconds since " + DateTimeFormatter.ISO_ZONED_DATE_TIME.format(fixedTimeOffset)
    }
    addNetcdfVariable(netcdfFile, timeDimensions, timeDimName, DataType.INT, TIME, TIME, units, "T")
  }

  import java.io.IOException
  import java.util

  private[netcdf] def sanitizeVariableName(bandName: String): String = {
    val trimmed = Option(bandName).getOrElse("").trim
    val replaced = trimmed.flatMap { c =>
      if (c < 0x20 || c == 0x7F) ""
      else if (c.isWhitespace || c == '/' || c == '.' || c == '\\') "_"
      else c.toString
    }
    if (replaced.isEmpty) "band"
    else {
      val cp = replaced.codePointAt(0)
      val validLeading = cp > 0x7F || ('A' <= cp && cp <= 'Z') || ('a' <= cp && cp <= 'z') || ('0' <= cp && cp <= '9') || cp == '_'
      if (validLeading) replaced else s"band_$replaced"
    }
  }

  private[netcdf] def resolveBandVariableNames(bandNames: Seq[String], reservedNames: Set[String], logChanges: Boolean = false): Seq[String] = {
    val used = scala.collection.mutable.HashSet[String](reservedNames.toSeq: _*)
    bandNames.map { bandName =>
      val base = sanitizeVariableName(bandName)
      var candidate = base
      var suffix = 1
      while (used.contains(candidate)) {
        candidate = s"${base}_$suffix"
        suffix += 1
      }
      used += candidate
      if (logChanges && candidate != bandName) {
        logger.info(s"Normalized NetCDF variable name for band '$bandName' to '$candidate'")
      }
      candidate
    }
  }

  @nowarn("cat=deprecation")
  private def addNetcdfVariable(netcdfFile: NetcdfFileWriter, dimensions: util.ArrayList[Dimension], variableName: String, dataType: DataType, standardName: String, longName: String, units: String, axis: String, fillValue: Option[Number] = None, coordinates: String = null): Variable = {
    val variable = netcdfFile.addVariable(variableName, dataType, dimensions)
    if (variable == null) {
      throw new IllegalArgumentException(s"Failed to add NetCDF variable '$variableName' (duplicate or unsupported variable name).")
    }
    if (standardName != null) netcdfFile.addVariableAttribute(variable, new Attribute("standard_name", standardName))
    if (longName != null) netcdfFile.addVariableAttribute(variable, new Attribute("long_name", longName))
    if (units != null) netcdfFile.addVariableAttribute(variable, new Attribute("units", units))
    if (axis != null) netcdfFile.addVariableAttribute(variable, new Attribute("axis", axis))
    fillValue.foreach(v => if (v.intValue() != Integer.MIN_VALUE) netcdfFile.addVariableAttribute(variable, new Attribute("_FillValue", v)))
    if (coordinates != null) netcdfFile.addVariableAttribute(variable, new Attribute("coordinates", coordinates))
    variable
  }

  @nowarn("cat=deprecation")
  private def addNetcdfBandsMetadata(netcdfFile: NetcdfFileWriter, variable: Variable, bandsMetadata:java.util.Map[String,String]): Unit = {
    if (bandsMetadata.containsKey("SCALE")) netcdfFile.addVariableAttribute(variable, new Attribute("scale_factor", bandsMetadata.get("SCALE").toFloat))
    if (bandsMetadata.containsKey("OFFSET")) netcdfFile.addVariableAttribute(variable, new Attribute("add_offset", bandsMetadata.get("OFFSET").toFloat))
  }

  private def statisticsFromRaster(rasters: Seq[Raster[MultibandTile]], bandNames: Seq[String], addBandsStats: Boolean): Map[String, util.HashMap[String, Any]] = {
    if (addBandsStats) {
      bandNames.zipWithIndex.map { case (name, bandId) =>
        name -> convertStatsToMap(rasters.map(raster => computeStatsTile(raster.tile.band(bandId))).reduce(combineStats))
      }.toMap
    } else Map.empty
  }

  private def bandsStatistics(tile:Tile, bandStat:collection.mutable.Map[String,(Stats)], bandName:String): Unit = {
    val tempStats = computeStatsTile(tile)
    val result =
      if (bandStat.contains(bandName)) combineStats(bandStat(bandName), tempStats)
      else tempStats
    bandStat.update(bandName,result)
  }

  private def netCdfDataType(cellType: CellType): (DataType, Option[Number]) =
    cellType match {
      case BitCellType => (DataType.UBYTE, None)
      case ByteCellType => (DataType.BYTE, None)
      case UByteCellType => (DataType.UBYTE, None)
      case ShortCellType => (DataType.SHORT, None)
      case UShortCellType => (DataType.USHORT, None)
      case IntCellType => (DataType.INT, None)
      case FloatCellType => (DataType.FLOAT, None)
      case DoubleCellType => (DataType.DOUBLE, None)
      case ByteConstantNoDataCellType => (DataType.BYTE, Some(byteNODATA))
      case UByteConstantNoDataCellType => (DataType.UBYTE, Some(ubyteNODATA))
      case ShortConstantNoDataCellType => (DataType.SHORT, Some(shortNODATA))
      case UShortConstantNoDataCellType => (DataType.USHORT, Some(ushortNODATA))
      case IntConstantNoDataCellType => (DataType.INT, Some(NODATA))
      case FloatConstantNoDataCellType => (DataType.FLOAT, Some(floatNODATA))
      case DoubleConstantNoDataCellType => (DataType.DOUBLE, Some(doubleNODATA))
      case ct: ByteUserDefinedNoDataCellType => (DataType.BYTE, Some(ct.noDataValue))
      case ct: UByteUserDefinedNoDataCellType => (DataType.UBYTE, Some(ct.widenedNoData.asInt))
      case ct: ShortUserDefinedNoDataCellType => (DataType.SHORT, Some(ct.noDataValue))
      case ct: UShortUserDefinedNoDataCellType => (DataType.USHORT, Some(ct.widenedNoData.asInt.toShort))
      case ct: IntUserDefinedNoDataCellType => (DataType.INT, Some(ct.widenedNoData.asInt))
      case ct: FloatUserDefinedNoDataCellType => (DataType.FLOAT, Some(ct.noDataValue))
      case ct: DoubleUserDefinedNoDataCellType => (DataType.DOUBLE, Some(ct.noDataValue))
    }

  @nowarn("cat=deprecation")
  @throws[IOException]
  @throws[InvalidRangeException]
  private def writeTime(dimName:String, netcdfFile: NetcdfFileWriter, convertedTimeArray: Seq[Int]): Unit = {
    val timeArray = new ArrayInt.D1(convertedTimeArray.length,false)
    for (i <- convertedTimeArray.indices) {
      timeArray.set(i, convertedTimeArray(i))
    }
    netcdfFile.write(dimName, timeArray)
  }


  @nowarn("cat=deprecation")
  @throws[IOException]
  @throws[InvalidRangeException]
  private def write1DValues(netcdfFile: NetcdfFileWriter, yValues: IndexedSeq[Double], variableName: String): Unit = {
    val yArray = new ArrayDouble.D1(yValues.length)
    for (i <- yValues.indices) {
      yArray.set(i, yValues(i))
    }
    netcdfFile.write(variableName, yArray)
  }
}
