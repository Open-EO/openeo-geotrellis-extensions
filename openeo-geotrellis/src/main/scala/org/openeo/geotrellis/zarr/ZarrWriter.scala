package org.openeo.geotrellis.zarr

import com.bc.zarr.ZarrConstants.{FILENAME_DOT_ZARRAY, FILENAME_DOT_ZATTRS, FILENAME_DOT_ZGROUP, ZARR_FORMAT}
import com.bc.zarr.chunk.ChunkReaderWriter
import com.bc.zarr.{CompressorFactory, DataType, ZarrHeader, ZarrUtils}
import com.bc.zarr.storage.FileSystemStore
import geotrellis.layer.{Boundable, SpaceTimeKey, SpatialComponent, SpatialKey}
import geotrellis.raster.{DoubleArrayTile, FloatArrayTile}
import geotrellis.raster.{BitCellType, ByteCellType, ByteConstantNoDataCellType, ByteUserDefinedNoDataCellType, CellType, DoubleCellType, DoubleConstantNoDataCellType, DoubleUserDefinedNoDataCellType, FloatCellType, FloatConstantNoDataCellType, FloatUserDefinedNoDataCellType, IntCellType, IntConstantNoDataCellType, IntUserDefinedNoDataCellType, MultibandTile, NODATA, ShortCellType, ShortConstantNoDataCellType, ShortUserDefinedNoDataCellType, UByteCellType, UByteConstantNoDataCellType, UByteUserDefinedNoDataCellType, UShortCellType, UShortConstantNoDataCellType, UShortUserDefinedNoDataCellType, byteNODATA, doubleNODATA, floatNODATA, shortNODATA, ubyteNODATA, ushortNODATA}
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD}
import geotrellis.vector.{Extent, ProjectedExtent}
import org.apache.spark.storage.StorageLevel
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
    val metadataContent = new java.util.HashMap[String,Object]()
    if (zarrOptions.numberBands > 1) {
      checkBandNames(zarrOptions.bandNames)
    }
    val metadata = rdd.metadata
    val cellType = metadata.cellType
    val (zarrType: DataType,fillValue:Option[Number]) = toZarrType(cellType)
    logger.debug(s"Writing Zarr with bandNames: ${zarrOptions.bandNames.mkString("Array(", ", ", ")")}, cellType: $cellType, zarrType: $zarrType, fillValue: $fillValue")

    val tileRows = metadata.tileRows
    val tileCols = metadata.tileCols
    val byteOrder = ByteOrder.BIG_ENDIAN
    val compressor = CompressorFactory.createDefaultCompressor()


    val (xValues, yValues) = OutputPreprocessing.pixelCenterCoordinates(croppedExtent, metadata.cellwidth, metadata.cellheight, cols, rows)

    val keys = rdd.keys.collect()
    val shapeOri = Array[Int](rows, cols)
    val chunkOri = Array[Int](tileRows, tileCols)
    val (timeValues: Map[Long,Int],shape,chunk,isTemporal) = keys match {
      case m: Array[SpaceTimeKey] =>
        val tempKey = m.map(_.temporalKey.instant)
        val dist = tempKey.distinct.sorted
        writeVariables(path,"time",dist, metadataContent)
        (dist.zipWithIndex.toMap, dist.length+:shapeOri, 1+:chunkOri,true)
      case _ => (Map[Long,Int](),shapeOri,chunkOri, false)
    }

    if (zarrOptions.numberBands > 1) {
      for (bandName <- zarrOptions.bandNames){
        writeFile(path, bandName,FILENAME_DOT_ZATTRS, new dataAttribute(metadata,croppedExtent,rows,cols,zarrOptions,isTemporal), metadataContent)
      }
    } else{
      writeFile(path, getGroupName(path),FILENAME_DOT_ZATTRS, new dataAttribute(metadata,croppedExtent,rows,cols,zarrOptions,isTemporal), metadataContent)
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


    rdd.foreach{ case (k, multibandTileLayer) =>
      writeData(multibandTileLayer,k,path,zarrOptions,tileRows,tileCols,zarrType,fillValue,timeValues)
    }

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

    val (startDatetime, endDatetime) =
      if (isTemporal) {
        val instants = timeValues.keys.toSeq.sorted
        (formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(instants.head), ZoneOffset.UTC)),
          formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(instants.last), ZoneOffset.UTC)))
      } else (zarrOptions.startDatetime, zarrOptions.endDatetime)
    Item(id = UUID.randomUUID().toString, datetime = null,
      projectedExtent = ProjectedExtent(fixBboxLargerThanWorld(croppedExtent, metadata.crs), metadata.crs),
      // TODO: zipping (if requested) is done by the caller, which then has to update this asset's href and type.
      assets = Collections.singletonMap("openEO", Asset(path, cellType, MediaType.Zarr)),
      startDatetime = startDatetime, endDatetime = endDatetime)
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

  private def writeData[K: SpatialComponent: Boundable : ClassTag](multibandTileLayer: MultibandTile, k:K, path:String, options: ZarrOptions, tileRows:Int, tileCols:Int, zarrType:DataType, fillValue:Option[Number], timeValues:Map[Long,Int]): Unit = {
    val spatialKey:SpatialKey = k match {
      case key: SpatialKey => key
      case key: SpaceTimeKey => key.spatialKey
    }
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
      val indexOri = Array(spatialKey.row, spatialKey.col)
      val (chunk,index) = k match {
        case _:SpatialKey => (chunkOri,indexOri)
        case key:SpaceTimeKey =>
          val timeIndex= timeValues(key.temporalKey.instant)
          (1 +: chunkOri, timeIndex +: indexOri)
      }
      val source = factory(dataType, chunk, bandArray)
      val chunkFilename = ZarrUtils.createChunkFilename(index, ".")
      if (bandCount > 1) {
        if (bandCount != options.numberBands) throw new Exception(s"save_result zarr: the expected number of band is ${options.numberBands}, but was $bandCount")
        val bandName = options.bandNames(nTiles)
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

