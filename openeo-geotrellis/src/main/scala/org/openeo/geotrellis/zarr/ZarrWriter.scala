package org.openeo.geotrellis.zarr

import com.bc.zarr.ZarrConstants.{FILENAME_DOT_ZARRAY, FILENAME_DOT_ZATTRS, FILENAME_DOT_ZGROUP, ZARR_FORMAT}
import com.bc.zarr.chunk.ChunkReaderWriter
import com.bc.zarr.{CompressorFactory, DataType, ZarrHeader, ZarrUtils}
import com.bc.zarr.storage.FileSystemStore
import geotrellis.layer.{Boundable, LayoutDefinition, SpaceTimeKey, SpatialComponent, SpatialKey, TileLayerMetadata}
import geotrellis.raster.crop.Crop.Options
import geotrellis.raster.{CroppedTile, DoubleArrayTile, FloatArrayTile, GridBounds, Tile}
import geotrellis.vector.Extent
import geotrellis.raster.{BitCellType, ByteCellType, ByteConstantNoDataCellType, ByteUserDefinedNoDataCellType, CellType, DoubleCellType, DoubleConstantNoDataCellType, DoubleUserDefinedNoDataCellType, FloatCellType, FloatConstantNoDataCellType, FloatUserDefinedNoDataCellType, IntCellType, IntConstantNoDataCellType, IntUserDefinedNoDataCellType, MultibandTile, NODATA, ShortCellType, ShortConstantNoDataCellType, ShortUserDefinedNoDataCellType, UByteCellType, UByteConstantNoDataCellType, UByteUserDefinedNoDataCellType, UShortCellType, UShortConstantNoDataCellType, UShortUserDefinedNoDataCellType, byteNODATA, doubleNODATA, floatNODATA, shortNODATA, ubyteNODATA, ushortNODATA}
import geotrellis.spark._
import geotrellis.vector.ProjectedExtent
import org.apache.spark.storage.StorageLevel
import org.openeo.geotrellis.GeneralUtils.gridBoundsFor
import org.openeo.geotrellis.OutputPreprocessing
import org.slf4j.LoggerFactory
import ucar.ma2.Array.factory

import org.openeo.geotrellis.GeneralUtils.fixBboxLargerThanWorld
import org.openeo.geotrellis.stac.{Asset, Item, MediaType, formatDate}

import java.io.OutputStreamWriter
import java.nio.ByteOrder
import java.nio.file.Paths
import java.time.{Instant, ZoneOffset, ZonedDateTime}
import java.util.{Collections, UUID}
import scala.reflect.ClassTag

object ZarrWriter {

  val logger = LoggerFactory.getLogger(ZarrWriter.getClass)

  def saveZarr(rdd:MultibandTileLayerRDD[SpaceTimeKey],path:String, zarrOptions: ZarrOptions): Item = {
    saveZarrGeneric(rdd,path,zarrOptions)
  }

  def saveZarrSpatial(rdd:MultibandTileLayerRDD[SpatialKey],path:String, zarrOptions: ZarrOptions): Item = {
    saveZarrGeneric(rdd,path,zarrOptions)
  }

  def saveZarrGeneric[K: SpatialComponent: Boundable : ClassTag](inputRdd:MultibandTileLayerRDD[K],path:String, zarrOptions: ZarrOptions): Item = {
    // Tiles are written by key index, so the layout must start at the (cropped) extent used for the coordinates.
    val (gridBounds, croppedExtent, preprocessed) = OutputPreprocessing.preProcess(inputRdd, zarrOptions.cropBounds, retainNoDataTiles = true, alignLayoutToCrop = true)
    val rdd: MultibandTileLayerRDD[K] = ContextRDD(preprocessed, preprocessed.metadata)
    rdd.persist(StorageLevel.MEMORY_AND_DISK)
    try writeZarr(rdd, gridBounds.height, gridBounds.width, croppedExtent, path, zarrOptions)
    finally rdd.unpersist()
  }

  private def writeZarr[K: SpatialComponent: Boundable : ClassTag](rdd: MultibandTileLayerRDD[K], rows: Int, cols: Int,
                                                                   croppedExtent: Extent, path: String, zarrOptions: ZarrOptions): Item = {
    if (zarrOptions.numberBands > 1) {
      checkBandNames(zarrOptions.bandNames)
    }
    val metadata = rdd.metadata
    val cellType = metadata.cellType
    val (zarrType: DataType,fillValue:Option[Number]) = toZarrType(cellType)
    logger.debug(s"Writing Zarr with bandNames: ${zarrOptions.bandNames.mkString("Array(", ", ", ")")}, cellType: $cellType, zarrType: $zarrType, fillValue: $fillValue")

    val tileRows = metadata.tileRows
    val tileCols = metadata.tileCols

    val timeAxis = timeAxisOf(rdd.keys.collect())
    val metadataContent = writeStoreMetadata(path, metadata, zarrOptions, croppedExtent, rows, cols, zarrType, fillValue, timeAxis, timeAxisInAttributes = false)
    val timeValues: Map[Long, Int] = timeAxis.map(_.zipWithIndex.toMap).getOrElse(Map[Long, Int]())

    rdd.foreach{ case (k, multibandTileLayer) =>
      writeData(multibandTileLayer,k,path,zarrOptions.numberBands,zarrOptions.bandNames,tileRows,tileCols,zarrType,fillValue,timeValues)
    }

    writeConsolidatedMetadata(path, metadataContent)

    val (startDatetime, endDatetime) = timeAxis match {
      case Some(instants) =>
        (formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(instants.head), ZoneOffset.UTC)),
          formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(instants.last), ZoneOffset.UTC)))
      case None => (zarrOptions.startDatetime, zarrOptions.endDatetime)
    }
    Item(id = UUID.randomUUID().toString, datetime = null,
      projectedExtent = ProjectedExtent(fixBboxLargerThanWorld(croppedExtent, metadata.crs), metadata.crs),
      // TODO: zipping (if requested) is done by the caller, which then has to update this asset's href and type.
      assets = Collections.singletonMap("openEO", Asset(path, cellType, MediaType.Zarr)),
      startDatetime = startDatetime, endDatetime = endDatetime)
  }

  /**
   * Writes one shard of a larger Zarr output: only the chunks of the shard are written, at the position they have in
   * the grid of the complete output (see [[planShards]]), without realigning the layout.
   *
   * The first shard that has data (no `reference` in the options) also creates the structure and metadata of the store
   * and determines the time axis. The result of that shard has to be set as `reference` of all other shards, which are
   * validated against it: they fail on a different data type or on a date that is not part of the time axis.
   * [[finalizeZarr]] writes the consolidated metadata once all shards are done.
   *
   * Writing a chunk twice is harmless, so a retried shard overwrites its previous attempt.
   */
  def saveZarrShard(rdd: MultibandTileLayerRDD[SpaceTimeKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    saveZarrShardGeneric(rdd, path, zarrOptions)
  }

  def saveZarrShardSpatial(rdd: MultibandTileLayerRDD[SpatialKey], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    saveZarrShardGeneric(rdd, path, zarrOptions)
  }

  def saveZarrShardGeneric[K: SpatialComponent: Boundable : ClassTag](inputRdd: MultibandTileLayerRDD[K], path: String, zarrOptions: ZarrOptions): ZarrShardResult = {
    val plan = zarrOptions.shardPlan.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard plan was set"))
    val shard = zarrOptions.shard.getOrElse(throw new IllegalArgumentException("save_result zarr: no shard was set"))
    val metadata = inputRdd.metadata
    if (metadata.tileCols != plan.tileCols || metadata.tileRows != plan.tileRows) {
      throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has ${metadata.tileCols}x${metadata.tileRows} pixel tiles, but ${plan.tileCols}x${plan.tileRows} was planned")
    }
    val (rowOffset, colOffset) = chunkOffset(metadata.layout, plan.outputExtent).getOrElse(
      throw new IllegalStateException(s"save_result zarr: the layout ${metadata.layout.extent} of shard ${shard.index} is not aligned with the output grid at ${plan.outputExtent}"))

    if (zarrOptions.numberBands > 1) {
      checkBandNames(zarrOptions.bandNames)
    }
    val (zarrType: DataType, fillValue: Option[Number]) = toZarrType(metadata.cellType)
    val fillValueDescription = fillValue.map(_.toString).getOrElse("")
    logger.info(s"Writing Zarr shard ${shard.index} (chunks ${shard.chunkBounds}, offset ($rowOffset, $colOffset)) with cellType: ${metadata.cellType}, zarrType: $zarrType, fillValue: $fillValue")

    val tileRows = metadata.tileRows
    val tileCols = metadata.tileCols
    val tileLayout = metadata.tileLayout
    val chunkBounds = shard.chunkBounds
    val bandNames = zarrOptions.bandNames
    val numberBands = zarrOptions.numberBands

    // like the unsharded save: whatever lies beyond the output extent becomes nodata, so the chunks at its border are identical
    val shardRdd = inputRdd
      .crop(plan.outputExtent, Options(force = false))
      // the key is shifted to the position of its chunk in the output grid, which is also the grid of the shard chunks
      .filter { case (k, _) =>
        val spatialKey = spatialKeyOf(k)
        chunkBounds.contains(spatialKey.col + colOffset, spatialKey.row + rowOffset)
      }
      .map { case (k, multibandTile) =>
        // tiles are written at their full size, also at the border of the extent
        (k, multibandTile.mapBands((_: Int, t: Tile) => CroppedTile(t, GridBounds(0, 0, tileLayout.tileCols - 1, tileLayout.tileRows - 1))))
      }

    zarrOptions.reference match {
      case Some(reference) =>
        if (reference.zarrType != zarrType.toString || reference.fillValue != fillValueDescription) {
          throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has data type ${zarrType.toString} with fill value '$fillValueDescription', but the output was initialised with ${reference.zarrType} with fill value '${reference.fillValue}'")
        }
        if (!reference.bandNames.sameElements(bandNames)) {
          throw new IllegalStateException(s"save_result zarr: shard ${shard.index} has bands ${bandNames.mkString(",")}, but the output was initialised with ${reference.bandNames.mkString(",")}")
        }
        val timeValues = reference.timeIndex
        val chunkCounter = inputRdd.sparkContext.longAccumulator(s"zarr chunks of shard ${shard.index}")
        shardRdd.foreach { case (k, multibandTile) =>
          writeData(multibandTile, k, path, numberBands, bandNames, tileRows, tileCols, zarrType, fillValue, timeValues, rowOffset, colOffset)
          chunkCounter.add(1)
        }
        new ZarrShardResult(reference.zarrType, reference.fillValue, reference.bandNames, reference.hasTimeDimension, reference.timeAxis, metadataWritten = false, chunkCounter.sum, reference.metadataContent)

      case None =>
        shardRdd.persist(StorageLevel.MEMORY_AND_DISK)
        try {
          // computes and caches the shard
          val keys = shardRdd.keys.collect()
          if (keys.isEmpty) {
            logger.info(s"Zarr shard ${shard.index} has no data")
            new ZarrShardResult(zarrType.toString, fillValueDescription, bandNames, hasTimeDimension = false, Array.emptyLongArray, metadataWritten = false, 0L, new java.util.HashMap[String, Object]())
          } else {
            val timeAxis = timeAxisOf(keys)
            val metadataContent = writeStoreMetadata(path, metadata, zarrOptions, plan.outputExtent, plan.rows, plan.cols, zarrType, fillValue, timeAxis, timeAxisInAttributes = true)
            val timeValues: Map[Long, Int] = timeAxis.map(_.zipWithIndex.toMap).getOrElse(Map[Long, Int]())
            val chunkCounter = inputRdd.sparkContext.longAccumulator(s"zarr chunks of shard ${shard.index}")
            shardRdd.foreach { case (k, multibandTile) =>
              writeData(multibandTile, k, path, numberBands, bandNames, tileRows, tileCols, zarrType, fillValue, timeValues, rowOffset, colOffset)
              chunkCounter.add(1)
            }
            new ZarrShardResult(zarrType.toString, fillValueDescription, bandNames, timeAxis.isDefined, timeAxis.getOrElse(Array.emptyLongArray), metadataWritten = true, chunkCounter.sum, metadataContent)
          }
        } finally {
          shardRdd.unpersist()
        }
    }
  }

  /** Marks a sharded output as complete by writing its consolidated metadata. */
  def finalizeZarr(path: String, initialisingShard: ZarrShardResult): Unit = {
    if (!initialisingShard.metadataWritten) {
      throw new IllegalArgumentException("save_result zarr: the shard to finalize with did not initialise the output")
    }
    writeConsolidatedMetadata(path, initialisingShard.metadataContent)
  }

  /**
   * Divides the output of a single save of the layer with the given metadata into shards of `shardSizePixels` x `shardSizePixels`
   * pixels (smaller at the border). Shards are aligned with the chunks of the output.
   *
   * @param cropBounds the extent that is saved, in the CRS of the layer; null for the extent of the layer
   */
  def planShards(metadata: TileLayerMetadata[_], cropBounds: Extent, shardSizePixels: Int): ZarrShardPlan = {
    val tileCols = metadata.tileCols
    val tileRows = metadata.tileRows
    if (shardSizePixels <= 0 || shardSizePixels % tileCols != 0 || shardSizePixels % tileRows != 0) {
      throw new IllegalArgumentException(s"save_result zarr: the shard size $shardSizePixels is not a multiple of the chunk size ${tileCols}x$tileRows")
    }

    // same grid as OutputPreprocessing.preProcess
    val re = metadata.toRasterExtent()
    val gridBounds = gridBoundsFor(re, Option(cropBounds).getOrElse(metadata.extent), clamp = true)
    val outputExtent = re.extentFor(gridBounds, clamp = false)
    val rows = gridBounds.height
    val cols = gridBounds.width
    val cellWidth = metadata.cellwidth
    val cellHeight = metadata.cellheight

    val chunkCols = (cols + tileCols - 1) / tileCols
    val chunkRows = (rows + tileRows - 1) / tileRows
    val shardCols = shardSizePixels / tileCols
    val shardRows = shardSizePixels / tileRows

    val shards = new java.util.ArrayList[ShardInfo]()
    for (rowMin <- 0 until chunkRows by shardRows; colMin <- 0 until chunkCols by shardCols) {
      val colMax = math.min(colMin + shardCols, chunkCols) - 1
      val rowMax = math.min(rowMin + shardRows, chunkRows) - 1
      val extent = Extent(
        outputExtent.xmin + colMin * tileCols * cellWidth,
        math.max(outputExtent.ymin, outputExtent.ymax - (rowMax + 1) * tileRows * cellHeight),
        math.min(outputExtent.xmax, outputExtent.xmin + (colMax + 1) * tileCols * cellWidth),
        outputExtent.ymax - rowMin * tileRows * cellHeight
      )
      shards.add(new ShardInfo(shards.size(), GridBounds(colMin, rowMin, colMax, rowMax), extent))
    }

    new ZarrShardPlan(outputExtent, rows, cols, tileRows, tileCols, cellWidth, cellHeight,
      metadata.crs.epsgCode.getOrElse(-1), chunkOffset(metadata.layout, outputExtent).isDefined, shards)
  }

  /** Position (row, column), in chunks, of the first tile of the layout in the grid starting at the upper left corner of the output. */
  private def chunkOffset(layout: LayoutDefinition, outputExtent: Extent): Option[(Int, Int)] = {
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

  private def spatialKeyOf[K](k: K): SpatialKey = k match {
    case key: SpatialKey => key
    case key: SpaceTimeKey => key.spatialKey
  }

  /** Sorted distinct instants of the keys, if they have a time dimension. */
  private def timeAxisOf[K](keys: Array[K]): Option[Array[Long]] = keys match {
    case m: Array[SpaceTimeKey] => Some(m.map(_.temporalKey.instant).distinct.sorted)
    case _ => None
  }

  /**
   * Writes the structure of the store and returns its metadata for [[writeConsolidatedMetadata]].
   *
   * @param timeAxis             instants of the time dimension, if there is one
   * @param timeAxisInAttributes derive the temporal extent from the time axis instead of from the layer metadata
   */
  private def writeStoreMetadata[K: SpatialComponent: Boundable : ClassTag](path: String, metadata: TileLayerMetadata[K], zarrOptions: ZarrOptions, extent: Extent, rows: Int, cols: Int, zarrType: DataType, fillValue: Option[Number], timeAxis: Option[Array[Long]], timeAxisInAttributes: Boolean): java.util.HashMap[String, Object] = {
    val metadataContent = new java.util.HashMap[String, Object]()
    val byteOrder = ByteOrder.BIG_ENDIAN
    val compressor = CompressorFactory.createDefaultCompressor()

    val (xValues, yValues) = OutputPreprocessing.pixelCenterCoordinates(extent, metadata.cellwidth, metadata.cellheight, cols, rows)

    val shapeOri = Array[Int](rows, cols)
    val chunkOri = Array[Int](metadata.tileRows, metadata.tileCols)
    val (shape, chunk, isTemporal) = timeAxis match {
      case Some(instants) =>
        writeVariables(path, "time", instants, metadataContent)
        (instants.length +: shapeOri, 1 +: chunkOri, true)
      case None => (shapeOri, chunkOri, false)
    }

    val attributes = new dataAttribute(metadata, extent, rows, cols, zarrOptions, isTemporal, if (timeAxisInAttributes) timeAxis else None)
    if (zarrOptions.numberBands > 1) {
      for (bandName <- zarrOptions.bandNames){
        writeFile(path, bandName,FILENAME_DOT_ZATTRS, attributes, metadataContent)
      }
    } else{
      writeFile(path, getGroupName(path),FILENAME_DOT_ZATTRS, attributes, metadataContent)
    }
    val zarrHeader = new ZarrHeader(shape, chunk, zarrType.toString, byteOrder, fillValue.getOrElse(0), compressor, ".")
    if (zarrOptions.numberBands > 1) {
      for (bandName <- zarrOptions.bandNames){
        writeFile(path, bandName, FILENAME_DOT_ZARRAY, zarrHeader, metadataContent)
      }
    } else{
      writeFile(path, getGroupName(path), FILENAME_DOT_ZARRAY, zarrHeader, metadataContent)
    }

    writeVariables(path,"x",xValues.toArray, metadataContent)
    writeVariables(path,"y",yValues.toArray, metadataContent)
    writeFile(path,"",FILENAME_DOT_ZGROUP,null, metadataContent)
    metadataContent
  }

  private def writeConsolidatedMetadata(path: String, metadataContent: java.util.HashMap[String, Object]): Unit = {
    try {
      val metadata = new java.util.LinkedHashMap[String, Object]()
      metadata.put("zarr_consolidated_format", Integer.valueOf(1))
      metadata.put("metadata", metadataContent)
      val os = new FileSystemStore(Paths.get(path)).getOutputStream(".zmetadata")
      val writer = new OutputStreamWriter(os)
      try ZarrUtils.toJson(metadata, writer, true)
      finally {
        if (os != null) os.close()
        if (writer != null) writer.close()
      }
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to write to .zmetadata : ${t.getMessage}", t)
        throw t
    }
  }

  private def toZarrType(cellType: CellType): (DataType, Option[Number])= {
    cellType match {
      case BitCellType => (DataType.u1,None)
      case ByteCellType => (DataType.i1,None)
      case UByteCellType => (DataType.u1,None)
      case ShortCellType => (DataType.i2,None)
      case UShortCellType => (DataType.u2,None)
      case IntCellType => (DataType.i4,None)
      case FloatCellType => (DataType.f4,None)
      case DoubleCellType => (DataType.f8,None)
      case ByteConstantNoDataCellType => (DataType.i1,Some(byteNODATA))
      case UByteConstantNoDataCellType => (DataType.u1,Some(ubyteNODATA))
      case ShortConstantNoDataCellType => (DataType.i2,Some(shortNODATA))
      case UShortConstantNoDataCellType => (DataType.u2,Some(ushortNODATA))
      case IntConstantNoDataCellType => (DataType.i4,Some(NODATA))
      case FloatConstantNoDataCellType => (DataType.f4,Some(floatNODATA))
      case DoubleConstantNoDataCellType => (DataType.f8,Some(doubleNODATA))
      case ct: ByteUserDefinedNoDataCellType => (DataType.i1,Some(ct.noDataValue))
      case ct: UByteUserDefinedNoDataCellType => (DataType.u1,Some(ct.widenedNoData.asInt))
      case ct: ShortUserDefinedNoDataCellType => (DataType.i2,Some(ct.noDataValue))
      case ct: UShortUserDefinedNoDataCellType => (DataType.u2,Some(ct.widenedNoData.asInt.toShort))
      case ct: IntUserDefinedNoDataCellType => (DataType.i4,Some(ct.noDataValue))
      case ct: FloatUserDefinedNoDataCellType => (DataType.f4,Some(ct.noDataValue))
      case ct: DoubleUserDefinedNoDataCellType => (DataType.f8,Some(ct.noDataValue))
    }
  }

  private def writeFile(rootPath:String,relPath:String, fileName:String, content:Any, metadataContent:java.util.HashMap[String,Object]):Unit = {
    val toWrite = content match {
      case attributes: ZarrAttributes => attributes.toMap
      case zarrHeader: ZarrHeader => zarrHeader
      case null =>
        val varMap = new java.util.HashMap[String,Int]()
        varMap.put(ZARR_FORMAT, 2)
        varMap
    }
    val fileRelPath = Paths.get(relPath).resolve(fileName).toString
    metadataContent.put(fileRelPath,toWrite)
    try {
      val os = new FileSystemStore(Paths.get(rootPath,relPath)).getOutputStream(fileName)
      val writer = new OutputStreamWriter(os)
      try ZarrUtils.toJson(toWrite, writer, true)
      finally {
        if (os != null) os.close()
        if (writer != null) writer.close()
      }
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to write to ${fileRelPath} : ${t.getMessage}", t)
        throw t
    }
  }

  private def writeVariables[T <: AnyVal](path:String, name: String, value:Array[T],metadataContent:java.util.HashMap[String,Object]): Unit = {
    val variablePath = path + "/" + name
    writeFile(path, name, FILENAME_DOT_ZATTRS,new variableAttribute(name), metadataContent)
    val store = new FileSystemStore(Paths.get(variablePath))
    val compressor = CompressorFactory.createDefaultCompressor()
    val byteOrder = ByteOrder.BIG_ENDIAN
    val length = value.length
    val shape = Array[Int](length)
    val dataTypeZarr = value match {
      case _:Array[Long] => DataType.i8
      case _:Array[Double] => DataType.f8
    }
    val zarHeader = new ZarrHeader(shape, shape, dataTypeZarr.toString, byteOrder, 0, compressor, ".")
    writeFile(path, name, FILENAME_DOT_ZARRAY, zarHeader, metadataContent)
    val chunkReaderWriter = ChunkReaderWriter.create(compressor, dataTypeZarr, byteOrder, shape, 0, store)
    val dataType = ucar.ma2.DataType.getType(value.getClass.getComponentType, false)
    val source = factory(dataType, shape, value)
    chunkReaderWriter.write("0", source)
  }

  private def writeData[K: SpatialComponent: Boundable : ClassTag](multibandTileLayer: MultibandTile, k:K, path:String, numberBands: Int, bandNames: Array[String], tileRows:Int, tileCols:Int, zarrType:DataType, fillValue:Option[Number], timeValues:Map[Long,Int], rowOffset: Int = 0, colOffset: Int = 0): Unit = {
    val spatialKey:SpatialKey = spatialKeyOf(k)
    val bandCount = multibandTileLayer.bandCount
    val compressor = CompressorFactory.createDefaultCompressor()

    val byteOrder = ByteOrder.BIG_ENDIAN

    (0 until bandCount).foreach(nTiles => {
      val band = multibandTileLayer.band(nTiles)
      // Tile.toArray() always returns Array[Int] (truncating floating point values), so use the native array for float/double cells
      val bandArray: AnyRef = band.toArrayTile() match {
        case t: FloatArrayTile => t.array
        case t: DoubleArrayTile => t.array
        case t if t.cellType.isFloatingPoint => t.toArrayDouble()
        case t => t.toArray()
      }
      val dataType = ucar.ma2.DataType.getType(bandArray.getClass.getComponentType, false)
      val chunkOri = Array[Int](tileRows, tileCols)
      val indexOri = Array(spatialKey.row + rowOffset, spatialKey.col + colOffset)
      val (chunk,index) = k match {
        case _:SpatialKey => (chunkOri,indexOri)
        case key:SpaceTimeKey =>
          val instant = key.temporalKey.instant
          val timeIndex = timeValues.getOrElse(instant, throw new IllegalStateException(s"save_result zarr: the time axis of the output does not contain ${key.temporalKey.time}"))
          (1 +: chunkOri, timeIndex +: indexOri)
      }
      val source = factory(dataType, chunk, bandArray)
      val chunkFilename = ZarrUtils.createChunkFilename(index, ".")
      if (bandCount > 1) {
        if (bandCount != numberBands) throw new Exception(s"save_result zarr: the expected number of band is ${numberBands}, but was $bandCount")
        val bandName = bandNames(nTiles)
        val store = new FileSystemStore(Paths.get(path + "/" + bandName))
        val chunkReaderWriter = ChunkReaderWriter.create(compressor, zarrType, byteOrder, chunk, fillValue.getOrElse(0), store)
        chunkReaderWriter.write(chunkFilename, source)
      } else{
        val store = new FileSystemStore(Paths.get(path + "/" + getGroupName( path)))
        val chunkReaderWriter = ChunkReaderWriter.create(compressor, zarrType, byteOrder, chunk, fillValue.getOrElse(0), store)
        chunkReaderWriter.write(chunkFilename, source)
      }

    })
  }

  private def getGroupName(path:String):String = {
    val split = path.split("/").last
    split.substring(0,split.length-5)
  }

  private def checkBandNames(bandNames: Array[String]):Unit = {
    for (bandName <- bandNames){
      if (bandName == "Undefined") throw new IllegalArgumentException("save_result zarr: Band names are not defined")
      if (bandName == "") throw new IllegalArgumentException("save_result zarr: Band names cannot be empty")
      for (character <- bandName) {
        if (!(character.isLetterOrDigit || character=='-' || character == '_'))
          throw new IllegalArgumentException(s"save_result zarr: Band names can only contain a-z, A-Z, 0-9, - or _, but had character $character")
      }
    }
  }
}

