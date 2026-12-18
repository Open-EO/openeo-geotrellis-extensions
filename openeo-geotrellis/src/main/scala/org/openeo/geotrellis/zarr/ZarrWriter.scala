package org.openeo.geotrellis.zarr

import com.fasterxml.jackson.databind.{ObjectMapper, SerializationFeature}
import dev.zarr.zarrjava.core.Attributes
import dev.zarr.zarrjava.store.FilesystemStore
import dev.zarr.zarrjava.v3.{Array => ZArray, DataType => ZDataType}
import geotrellis.layer.{Boundable, SpaceTimeKey, SpatialComponent, SpatialKey}
import geotrellis.raster.{BitCellType, ByteCellType, ByteConstantNoDataCellType, ByteUserDefinedNoDataCellType, CellType, DoubleArrayTile, DoubleCellType, DoubleConstantNoDataCellType, DoubleUserDefinedNoDataCellType, FloatArrayTile, FloatCellType, FloatConstantNoDataCellType, FloatUserDefinedNoDataCellType, IntCellType, IntConstantNoDataCellType, IntUserDefinedNoDataCellType, MultibandTile, NODATA, ShortCellType, ShortConstantNoDataCellType, ShortUserDefinedNoDataCellType, Tile, UByteCellType, UByteConstantNoDataCellType, UByteUserDefinedNoDataCellType, UShortCellType, UShortConstantNoDataCellType, UShortUserDefinedNoDataCellType, byteNODATA, doubleNODATA, floatNODATA, shortNODATA, ubyteNODATA, ushortNODATA}
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD}
import geotrellis.vector.ProjectedExtent
import org.apache.spark.HashPartitioner
import org.apache.spark.storage.StorageLevel
import org.openeo.geotrellis.OutputPreprocessing
import org.slf4j.LoggerFactory

import org.openeo.geotrellis.GeneralUtils.fixBboxLargerThanWorld
import org.openeo.geotrellis.stac.{Asset, Item, MediaType, formatDate}

import java.nio.file.{Files, Path, Paths}
import java.time.{Instant, ZoneOffset, ZonedDateTime}
import java.util.{Collections, UUID}
import scala.reflect.ClassTag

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

  private lazy val objectMapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)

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
    try {
      val rows = gridBounds.height
      val cols = gridBounds.width

      val bandNames: Array[String] =
        if (zarrOptions.numberBands > 1) {
          checkBandNames(zarrOptions.bandNames)
          zarrOptions.bandNames
        } else Array(getGroupName(path))

      val metadata = rdd.metadata
      val cellType = metadata.cellType
      val (zarrType: String, fillValue: Option[Number]) = toZarrType(cellType)
      val tileRows = metadata.tileRows
      val tileCols = metadata.tileCols

      val (xValues, yValues) = OutputPreprocessing.pixelCenterCoordinates(croppedExtent, metadata.cellwidth, metadata.cellheight, cols, rows)

      val keys = rdd.keys.collect()
      val shapeOri = Array[Int](rows, cols)
      val (timeValues: Map[Long, Int], shape: Array[Int], hasTemp: Boolean) = keys match {
        case m: Array[SpaceTimeKey] =>
          val dist = m.map(_.temporalKey.instant).distinct.sorted
          writeCoordinate(path, "time", "int64", Long.box(0L), dist)
          (dist.zipWithIndex.toMap, dist.length +: shapeOri, true)
        case _ => (Map[Long, Int](), shapeOri, false)
      }

      val (outerChunkShape, innerChunkShape) = resolveBlockLayout(shape, tileRows, tileCols, hasTemp, zarrOptions, zarrType)
      logger.debug(
        s"Writing Zarr with bandNames: ${zarrOptions.bandNames.mkString("Array(", ", ", ")")}, " +
          s"cellType: $cellType, zarrType: $zarrType, fillValue: $fillValue, " +
          s"outerChunkShape: ${outerChunkShape.mkString("[", ", ", "]")}, " +
          s"innerChunkShape: ${innerChunkShape.map(_.mkString("[", ", ", "]")).getOrElse("none")}"
      )

      val dataAttributes = new dataAttribute(metadata, croppedExtent, rows, cols, zarrOptions, hasTemp)
      // _FillValue lets xarray mask no-data; only set when the cell type defines no-data
      val noDataAttributes: Map[String, Object] =
        fillValue.map(v => Map[String, Object]("_FillValue" -> fillValueJson(zarrType, Some(v)))).getOrElse(Map.empty)
      for (bandName <- bandNames) {
        createArray(path, bandName, shape, outerChunkShape, zarrType, fillValueJson(zarrType, fillValue),
          dataAttributes, noDataAttributes, innerChunkShape)
      }

      writeCoordinate(path, "x", "float64", "NaN", xValues.toArray)
      writeCoordinate(path, "y", "float64", "NaN", yValues.toArray)

      val (blockT, blockY, blockX) =
        if (hasTemp) (outerChunkShape(0), outerChunkShape(1), outerChunkShape(2))
        else (1, outerChunkShape(0), outerChunkShape(1))

      if (blockT == 1 && blockY == tileRows && blockX == tileCols) {
        // Each GeoTrellis tile maps 1:1 to a single outer Zarr block (shard or chunk): write directly without shuffling.
        rdd.foreachPartition { partition =>
          if (partition.hasNext) {
            // Array handles are not serializable: open them once per partition.
            val store = new FilesystemStore(path)
            val arrays = bandNames.map(name => ZArray.open(store.resolve(name)))
            partition.foreach { case (key, multibandTile) =>
              writeData(multibandTile, key, arrays, tileRows, tileCols, cellType, zarrType, timeValues)
            }
          }
        }
      } else {
        writeAssembledBlocks(
          rdd, path, bandNames, rows, cols, tileRows, tileCols,
          shape, outerChunkShape, blockT, blockY, blockX, hasTemp,
          cellType, zarrType, fillValue, timeValues
        )
      }

      writeRootGroup(path, bandNames.toSeq ++ Seq("x", "y") ++ (if (hasTemp) Seq("time") else Seq.empty))

      val (startDatetime, endDatetime) =
        if (timeValues.nonEmpty) {
          (formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeValues.keys.min), ZoneOffset.UTC)),
            formatDate(ZonedDateTime.ofInstant(Instant.ofEpochMilli(timeValues.keys.max), ZoneOffset.UTC)))
        } else (zarrOptions.startDatetime, zarrOptions.endDatetime)
      Item(id = UUID.randomUUID().toString, datetime = null,
        projectedExtent = ProjectedExtent(fixBboxLargerThanWorld(croppedExtent, metadata.crs), metadata.crs),
        // TODO: zipping (if requested) is done by the caller, which then has to update this asset's href and type.
        assets = Collections.singletonMap("openEO", Asset(path, cellType, MediaType.Zarr)),
        startDatetime = startDatetime, endDatetime = endDatetime)
    } finally {
      rdd.unpersist(blocking = false)
    }
  }

  /**
   * Resolves the Zarr v3 outer `chunk_shape` (shard shape when sharding is enabled, or chunk shape when disabled)
   * and optional inner `chunk_shape` for the `sharding_indexed` codec.
   *
   * When sharding is enabled, each shard dimension is clamped to `ceil(arrayDim / chunkDim) * chunkDim`
   * so small outputs do not allocate oversized shard buffers while preserving `shardDim % chunkDim == 0`.
   */
  private[zarr] def resolveBlockLayout(
    shape: Array[Int],
    tileRows: Int,
    tileCols: Int,
    hasTemp: Boolean,
    zarrOptions: ZarrOptions,
    zarrType: String
  ): (Array[Int], Option[Array[Int]]) = {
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

    if (!zarrOptions.shardingEnabled) {
      validateBlockBufferSize(innerChunks, zarrType, "chunk_size")
      (innerChunks, None)
    } else {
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
      (shardShape, Some(innerChunks))
    }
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

  private def toZarrType(cellType: CellType): (String, Option[Number])= {
    cellType match {
      case BitCellType => ("uint8",None)
      case ByteCellType => ("int8",None)
      case UByteCellType => ("uint8",None)
      case ShortCellType => ("int16",None)
      case UShortCellType => ("uint16",None)
      case IntCellType => ("int32",None)
      case FloatCellType => ("float32",None)
      case DoubleCellType => ("float64",None)
      case ByteConstantNoDataCellType => ("int8",Some(byteNODATA))
      case UByteConstantNoDataCellType => ("uint8",Some(ubyteNODATA))
      case ShortConstantNoDataCellType => ("int16",Some(shortNODATA))
      case UShortConstantNoDataCellType => ("uint16",Some(ushortNODATA))
      case IntConstantNoDataCellType => ("int32",Some(NODATA))
      case FloatConstantNoDataCellType => ("float32",Some(floatNODATA))
      case DoubleConstantNoDataCellType => ("float64",Some(doubleNODATA))
      case ct: ByteUserDefinedNoDataCellType => ("int8",Some(ct.noDataValue))
      case ct: UByteUserDefinedNoDataCellType => ("uint8",Some(ct.widenedNoData.asInt))
      case ct: ShortUserDefinedNoDataCellType => ("int16",Some(ct.noDataValue))
      case ct: UShortUserDefinedNoDataCellType => ("uint16",Some(ct.widenedNoData.asInt))
      case ct: IntUserDefinedNoDataCellType => ("int32",Some(ct.noDataValue))
      case ct: FloatUserDefinedNoDataCellType => ("float32",Some(ct.noDataValue))
      case ct: DoubleUserDefinedNoDataCellType => ("float64",Some(ct.noDataValue))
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
    val consolidated = new java.util.TreeMap[String, Object]()
    nodeNames.foreach { name =>
      consolidated.put(name, objectMapper.readValue(Paths.get(path, name, MetadataFileName).toFile,
        classOf[java.util.LinkedHashMap[String, Object]]))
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
    writeJson(Paths.get(path), root, MetadataFileName)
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
      ZArray.create(new FilesystemStore(path).resolve(name), arrayMetadata, true)
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to create array $name in $path : ${t.getMessage}", t)
        throw t
    }
  }

  private def writeJson(dir: Path, content: Object, fileName: String): Unit = {
    val file = dir.resolve(fileName)
    try {
      Files.createDirectories(dir)
      objectMapper.writeValue(file.toFile, content)
    } catch {
      case t: Throwable =>
        logger.error(s"save_result zarr: Failed to write to $file : ${t.getMessage}", t)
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

  /**
   * Assembles GeoTrellis tiles into outer Zarr blocks (shards when sharding is enabled, or re-chunked blocks
   * when `chunk_size` differs from the RDD tile size) and writes each `(band, block)` once from a single task.
   *
   * Uses `repartitionAndSortWithinPartitions` keyed by `(bandIdx, blockT, blockY, blockX)` so each task streams
   * slices directly into one block buffer at a time without materialising all bands or all tiles of a shard in memory.
   */
  private def writeAssembledBlocks[K](
    rdd: MultibandTileLayerRDD[K],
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
    timeValues: Map[Long, Int]
  ): Unit = {
    val expectedBandCount = bandNames.length
    val blockElementCount = blockT * blockY * blockX

    val numBlocksT = if (hasTemp) math.max(1, (shape(0) + blockT - 1) / blockT) else 1
    val numBlocksY = math.max(1, (rows + blockY - 1) / blockY)
    val numBlocksX = math.max(1, (cols + blockX - 1) / blockX)
    val totalBandBlocks = math.max(1L, expectedBandCount.toLong * numBlocksT * numBlocksY * numBlocksX)
    val maxPartitions = math.max(rdd.getNumPartitions, rdd.sparkContext.defaultParallelism)
    val numPartitions = math.min(totalBandBlocks, maxPartitions.toLong).toInt

    val slices = rdd.flatMap { case (key, multibandTile) =>
      val (spatialKey, timeIndex) = key match {
        case spatial: SpatialKey => (spatial, 0)
        case spaceTime: SpaceTimeKey => (spaceTime.spatialKey, timeValues(spaceTime.temporalKey.instant))
        case other => throw new IllegalArgumentException(s"save_result zarr: unsupported key type ${other.getClass}")
      }
      val bandCount = multibandTile.bandCount
      if (bandCount != expectedBandCount) {
        throw new Exception(s"save_result zarr: the expected number of band is $expectedBandCount, but was $bandCount")
      }

      val tileY0 = spatialKey.row * tileRows
      val tileX0 = spatialKey.col * tileCols
      val activeY0 = math.max(0, tileY0)
      val activeX0 = math.max(0, tileX0)
      val activeY1 = math.min(tileY0 + tileRows, rows)
      val activeX1 = math.min(tileX0 + tileCols, cols)

      if (activeY0 >= activeY1 || activeX0 >= activeX1) {
        Iterator.empty
      } else {
        val bt = timeIndex / blockT
        val dstT = timeIndex - bt * blockT
        val firstBy = activeY0 / blockY
        val lastBy = (activeY1 - 1) / blockY
        val firstBx = activeX0 / blockX
        val lastBx = (activeX1 - 1) / blockX

        val out = new scala.collection.mutable.ArrayBuffer[((Int, Int, Int, Int), TileSlice)](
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
              out += (((b, bt, by, bx), TileSlice(dstT, dstRowOff, dstColOff, copyRows, copyCols, data)))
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
          val store = new FilesystemStore(path)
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

          var currentKey: (Int, Int, Int, Int) = null
          var currentBuf: AnyRef = null

          def flushCurrent(): Unit = {
            if (currentKey != null) {
              val (b, bt, by, bx) = currentKey
              val blockCoords: Array[Long] =
                if (hasTemp) Array(bt.toLong, by.toLong, bx.toLong)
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
                           timeValues: Map[Long, Int]): Unit = {
    val (spatialKey, timeIndex) = key match {
      case spatial: SpatialKey => (spatial, None)
      case spaceTime: SpaceTimeKey => (spaceTime.spatialKey, Some(timeValues(spaceTime.temporalKey.instant)))
      case other => throw new IllegalArgumentException(s"save_result zarr: unsupported key type ${other.getClass}")
    }
    val bandCount = multibandTile.bandCount
    if (bandCount != arrays.length) {
      throw new Exception(s"save_result zarr: the expected number of band is ${arrays.length}, but was $bandCount")
    }
    // Each tile is exactly one chunk; edge chunks may extend beyond the array shape, as allowed by Zarr.
    val chunkCoords: Array[Long] = (timeIndex.map(_.toLong).toSeq ++ Seq(spatialKey.row.toLong, spatialKey.col.toLong)).toArray
    val shape: Array[Int] = (timeIndex.map(_ => 1).toSeq ++ Seq(tileRows, tileCols)).toArray

    (0 until bandCount).foreach { b =>
      val band = multibandTile.band(b)
      if (band.cols != tileCols || band.rows != tileRows) {
        throw new Exception(s"save_result zarr: expected tile size ${tileCols}x$tileRows, but was ${band.cols}x${band.rows}")
      }
      val converted = if (band.cellType == cellType) band else band.convert(cellType)
      // Chunks that only contain the fill value are not written.
      arrays(b).writeChunk(chunkCoords, toUcarArray(converted, zarrType, shape))
    }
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
