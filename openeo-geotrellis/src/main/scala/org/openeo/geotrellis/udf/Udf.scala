package org.openeo.geotrellis.udf

import geotrellis.layer.{Bounds, KeyBounds, LayoutDefinition, SpaceTimeKey, SpatialKey, TemporalProjectedExtent, TileBounds}
import geotrellis.raster.{ArrayMultibandTile, CellSize, FloatArrayTile, MultibandTile, RasterExtent}
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD, withTilerMethods}
import geotrellis.vector.{Extent, MultiPolygon, ProjectedExtent}
import jep.{DirectNDArray, NDArray, SharedInterpreter}
import org.apache.spark.{Partitioner, SparkConf, SparkContext, SparkEnv}
import org.apache.spark.rdd.RDD
import org.openeo.geotrellis.OpenEOProcessScriptBuilder.logger
import org.openeo.geotrellis.{OpenEOProcesses, ProjectedPolygons}
import org.slf4j.LoggerFactory

import java.nio.{ByteBuffer, ByteOrder, FloatBuffer}
import java.util
import scala.jdk.CollectionConverters._
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.matching.Regex


class SpatialKeyPartitioner(numberOfPartitions: Int, rows: Int, minKeyCol: Int, minKeyRow: Int) extends Partitioner {
  override def numPartitions: Int = numberOfPartitions

  override def getPartition(key: Any): Int = {
      key match {
        case spatialKey: SpatialKey => rows * (spatialKey.col-minKeyCol) + (spatialKey.row-minKeyRow)
        // (SpatialKey, temporal window index)
        case (spatialKey: SpatialKey, _) => getPartition(spatialKey)
        case _ => throw new IllegalStateException(s"SpatialKeyPartitioner was used to partition non-spatial keys.")
      }
  }
}


object Udf {

  private val logger = LoggerFactory.getLogger("Python-Jep-Udf")

  private val SIZE_OF_FLOAT = 4

  private val gigaPattern: Regex = """^(\d+)(?:G|GB)$""".r
  private val megaPattern: Regex = """^(\d+)(?:M|MB)$""".r

  private val DEFAULT_IMPORTS =
    """
      |import collections
      |import datetime
      |import numpy as np
      |import xarray as xr
      |import openeo.metadata
      |from openeo.udf import UdfData
      |from openeo.udf.xarraydatacube import XarrayDataCube
      |from openeo_driver.errors import OpenEOApiException
      |""".stripMargin

  case class SpatialExtent(xmin : Double, val ymin : Double, val xmax : Double, ymax: Double, tileCols: Int, tileRows: Int)

  private def createExtentFromSpatialKey(layoutDefinition: LayoutDefinition,
                                         key: SpatialKey
                                         ): SpatialExtent = {
    val ex = layoutDefinition.extent
    val tileLayout = layoutDefinition.tileLayout
    val xrange = ex.xmax - ex.xmin
    val xinc = xrange / tileLayout.layoutCols
    val yrange = ex.ymax - ex.ymin
    val yinc = yrange / tileLayout.layoutRows
    SpatialExtent(
      ex.xmin + xinc * key.col,
      ex.ymax - yinc * (key.row + 1),
      ex.xmin + xinc * (key.col + 1),
      ex.ymax - yinc * key.row,
      tileCols=tileLayout.tileCols,
      tileRows=tileLayout.tileRows
    )
  }

  /**
   * Converts a DirectNDArray to an XarrayDataCube by adding coordinates and dimension labels.
   *
   * @param interp
   * @param directTile
   * @param tileShape
   *  Shape of the tile as a list [a,b,c,d].
   *    With,
   *      a: time     (#dates) (if exists)
   *      b: bands    (#bands) (if exists)
   *      c: y-axis   (#rows)
   *      d: x-axis   (#cols)
   * @param spatialExtent The extent of the tile + the number of cols and rows.
   * @param bandCoordinates A list of band names to act as coordinates for the band dimension (if exists).
   * @param overlapX The number of overlapping pixels in the x-direction.
   * @param overlapY The number of overlapping pixels in the y-direction.
   * @param timeCoordinates A list of dates to act as coordinates for the time dimension (if exists).
   */
  private def setXarraydatacubeInPython(interp: SharedInterpreter,
                                         directTile: DirectNDArray[FloatBuffer],
                                         tileShape: List[Int],
                                         spatialExtent: SpatialExtent,
                                         bandCoordinates: util.ArrayList[String],
                                         overlapX: Int = 0, overlapY: Int = 0,
                                         timeCoordinates: List[Long] = List(),
                                        ): Unit = {
    // Note: This method is a scala implementation of geopysparkdatacube._tile_to_datacube.
    interp.set("tile_shape", new util.ArrayList[Int](tileShape.asJava))
    interp.set("extent", spatialExtent)
    interp.set("overlap_x", overlapX)
    interp.set("overlap_y", overlapY)
    interp.set("band_names", bandCoordinates)
    interp.set("start_times", new util.ArrayList[Long](timeCoordinates.asJava))

    // Initialize coordinates and dimensions for the final xarray datacube.
    // TODO: Add message to OpenEOApiException:
    // \"\"\"In run_udf, the data has {b} bands, while the 'bands' dimension has {len_dim} labels. These labels were set on the dimension: {labels}. Please investigate if dimensions and labels are correct.\"\"\".format(b=band_count, len_dim = len(band_names), labels=str(band_names))
    interp.exec(
      """
        |coords = {}
        |dims = ('bands','y', 'x')
        |
        |# time coordinates if exists
        |if len(tile_shape) == 4:
        |    # There is a temporal dimension.
        |    time_coordinates = [datetime.datetime.utcfromtimestamp(start_time / 1000) for start_time in start_times]
        |    coords = {'t':time_coordinates}
        |    dims = ('t' ,'bands','y', 'x')
        |
        |# band names if exists
        |if band_names:
        |    coords['bands'] = band_names
        |    band_count = tile_shape[dims.index('bands')]
        |    if band_count != len(band_names):
        |        raise OpenEOApiException(status_code=400,message='')
        |
        |if extent is not None:
        |    gridx=(extent.xmax() - extent.xmin())/extent.tileRows()
        |    gridy=(extent.ymax() - extent.ymin())/extent.tileCols()
        |    xdelta=gridx*0.5*(tile_shape[-1]-extent.tileRows())
        |    ydelta=gridy*0.5*(tile_shape[-2]-extent.tileCols())
        |    xmin=extent.xmin()-xdelta-(overlap_x*gridx)
        |    xmax=extent.xmax()+xdelta+(overlap_x*gridx)
        |    ymin=extent.ymin()-ydelta-(overlap_y*gridx)
        |    ymax=extent.ymax()+ydelta+(overlap_y*gridy)
        |    coords['x']=np.linspace(xmin+0.5*gridx,xmax-0.5*gridx,tile_shape[-1],dtype=np.float32)
        |    coords['y']=np.linspace(ymax-0.5*gridy,ymin+0.5*gridy,tile_shape[-2],dtype=np.float32)
        |""".stripMargin)

    // Create a Datacube using the same area in memory as the Scala tile.
    interp.set("npCube", directTile)
    interp.exec(
      """
        |the_array = xr.DataArray(npCube, coords=coords, dims=dims, name="openEODataChunk")
        |datacube = XarrayDataCube(the_array)
        |""".stripMargin)
  }

  private def setContextInPython(interp: SharedInterpreter, context: util.HashMap[String, Any]): Unit = {
    interp.exec(
      """def pyjmap_to_dict(pyjmap):
        |  new_dict = {}
        |  pyjmap_str = "jep.PyJMap"
        |  for key in pyjmap:
        |    value = pyjmap[key]
        |    if pyjmap_str in str(type(value)):
        |      value = pyjmap_to_dict(value)
        |    new_dict[key] = value
        |  return new_dict""".stripMargin)

    interp.set("pyjmap_context", context)
    interp.exec("context = pyjmap_to_dict(pyjmap_context)")
  }

  private def callApplyMetadata(code: String,
                                layer: MultibandTileLayerRDD[SpaceTimeKey],
                                context: util.HashMap[String, Any],
                                bandNames: util.ArrayList[String],
                               ): Option[(LayoutDefinition, util.ArrayList[String])] = {
      if (code.contains("def apply_metadata(")) { // TODO: Better check
        val crsCode = layer.metadata.crs.epsgCode.get
        val stepSize = layer.metadata.layout.cellSize
        val cubeMetadata =
          s"""
            |import openeo.metadata
            |metadata = {
            |   "cube:dimensions": {
            |      "x": {"type": "spatial", "axis": "x", "step": ${stepSize.width}, "reference_system": $crsCode},
            |      "y": {"type": "spatial", "axis": "y", "step": ${stepSize.height}, "reference_system": $crsCode},
            |      "t": {"type": "temporal"},
            |      "band": {
            |         "type": "bands",
            |         "values": [${bandNames.asScala.map('"' + _ + '"').mkString(", ")}]
            |      }
            |   }
            |}
            |
            |""".stripMargin
        val (newCellSize, newBandNames) = layer.sparkContext.parallelize(Seq(1)).map(_=>{

          val interp = SharedInterpreterFactory.create()
          try {
            initInterpreter(interp)
            setContextInPython(interp, context)
            interp.exec(code)
            interp.exec(cubeMetadata)
            interp.exec("result_metadata = apply_metadata(openeo.metadata.CollectionMetadata(metadata), context)")
            // Only band name is enough, as the input is also just band name.
            // Otherwise, possible to return all metadata as JSON?
            val newBandNames = interp.getValue("[b.name for b in result_metadata.bands]").asInstanceOf[util.ArrayList[String]]
            val targetResolutionX:Double = interp.getValue("[d for d in result_metadata.spatial_dimensions if d.name == \"x\"][0].step").asInstanceOf[Double]
            val targetResolutionY:Double = interp.getValue("[d for d in result_metadata.spatial_dimensions if d.name == \"y\"][0].step").asInstanceOf[Double]
            (CellSize(targetResolutionX,targetResolutionY), newBandNames)
          } finally if (interp != null) closeInterpreter(interp)
        }).collect().apply(0)
        val ratioX = layer.metadata.layout.cellSize.width / newCellSize.width
        val ratioY = layer.metadata.layout.cellSize.height / newCellSize.height
        val newTileRows = (layer.metadata.layout.tileRows * ratioY).toInt
        val newTileCols = (layer.metadata.layout.tileCols * ratioX).toInt
        val newLayout = LayoutDefinition(RasterExtent(layer.metadata.layout.extent, newCellSize), newTileCols, newTileRows)
        logger.info(s"UDF applyMetadata returned this new layout: $newLayout")
        Some((newLayout, newBandNames))
      } else {
        None
      }
  }

  private val MEMORY_GUARD_MODULE = "_openeo_jep_memory_guard"

  private lazy val memoryGuardSource: String = {
    val source = scala.io.Source.fromURL(getClass.getResource("/org/openeo/geotrellis/udf/jep_memory_guard.py"))
    try source.mkString finally source.close()
  }

  /**
   * Soft limit on the memory used by UDFs in the JEP interpreter, see jep_memory_guard.py.
   * Like for regular PySpark workers, the limit is spark.executor.pyspark.memory (MiB if no unit is given).
   */
  private[udf] def udfMemoryLimitBytes(conf: Option[SparkConf] = Option(SparkEnv.get).map(_.conf)): Long = {
    val key = "spark.executor.pyspark.memory"
    try {
      conf.filter(_.contains(key)).map(_.getSizeAsMb(key) * 1024L * 1024L).getOrElse(-1L)
    } catch {
      case e: Exception =>
        logger.warn(s"Failed to determine $key, not limiting UDF memory: ${e.getMessage}")
        -1L
    }
  }

  private def initInterpreter(interp: SharedInterpreter): Unit = {
    interp.exec(DEFAULT_IMPORTS)
    val memoryLimitBytes = udfMemoryLimitBytes()
    if (memoryLimitBytes > 0) {
      logger.debug(s"Limiting JEP UDF memory to $memoryLimitBytes bytes.")
      enterMemoryGuard(interp, memoryLimitBytes)
    }
  }

  private def closeInterpreter(interp: SharedInterpreter): Unit = {
    try {
      if (udfMemoryLimitBytes() > 0) leaveMemoryGuard(interp)
    } catch {
      case e: Exception => logger.warn(s"Failed to leave the UDF memory guard: ${e.getMessage}")
    } finally {
      interp.close()
    }
  }

  private[udf] def enterMemoryGuard(interp: SharedInterpreter, memoryLimitBytes: Long): Unit = {
    interp.set("_memory_guard_source", memoryGuardSource)
    interp.exec(
      s"""import sys
         |if "$MEMORY_GUARD_MODULE" not in sys.modules:
         |    import types
         |    _memory_guard = types.ModuleType("$MEMORY_GUARD_MODULE")
         |    exec(_memory_guard_source, _memory_guard.__dict__)
         |    sys.modules.setdefault("$MEMORY_GUARD_MODULE", _memory_guard)
         |del _memory_guard_source
         |sys.modules["$MEMORY_GUARD_MODULE"].enter($memoryLimitBytes)
         |""".stripMargin)
  }

  private[udf] def leaveMemoryGuard(interp: SharedInterpreter): Unit = {
    // A pending UdfMemoryLimitExceeded can still be raised while leaving, so retry.
    var attempts = 0
    var done = false
    while (!done) {
      attempts += 1
      try {
        interp.exec(s"""import sys; sys.modules["$MEMORY_GUARD_MODULE"].leave()""")
        done = true
      } catch {
        case e: jep.JepException if attempts < 3 =>
          logger.debug(s"Retrying to leave the UDF memory guard: ${e.getMessage}")
      }
    }
  }

  private def checkOutputDtype(dtype: String): Unit = {
    if (!dtype.equals("float32"))
      throw new IllegalArgumentException("UDF returned a datacube dtype should be np.float32, but is: " + dtype)
  }

  private def checkOutputSpatialDimensions(resultDimensions: Seq[Int], tileRows: Int, tileCols: Int): Unit = {
    if (resultDimensions(resultDimensions.length - 2) != tileRows || resultDimensions.last != tileCols) {
      throw new IllegalArgumentException((
        "UDF returned a datacube that does not have the same rows and columns as the input cube. " +
          "Actual spatial dimensions: (%d, %d). Expected spatial dimensions: (%d, %d).")
        .format(resultDimensions(resultDimensions.length - 2), resultDimensions.last, tileRows, tileCols)
      )
    }
  }

  private def extractMultibandTileFromBuffer(resultBuffer: FloatBuffer, newNumberOfBands: Int,
                                             tileRows: Int, tileCols: Int): MultibandTile = {
    val tileSize = tileRows * tileCols
    val newBands = new ListBuffer[FloatArrayTile]()
    for (_b <- 1 to newNumberOfBands) {
      // Tile size remains the same because #cols and #rows are not changed by UDF.
      val tileData: Array[Float] = Array.fill(tileSize)(0)
      resultBuffer.get(tileData, 0, tileSize) // Copy buffer data to tile.
      newBands += FloatArrayTile(tileData, tileCols, tileRows)
    }
    new ArrayMultibandTile(newBands.toArray)
  }

  def runChunkPolygonUserCode(code: String,
                              layer: MultibandTileLayerRDD[SpaceTimeKey],
                              projectedPolygons: ProjectedPolygons,
                              bandNames: util.ArrayList[String],
                              context: util.HashMap[String, Any],
                              maskValue: java.lang.Double = null
                             ): MultibandTileLayerRDD[SpaceTimeKey] = {
    val projectedPolygonsNativeCRS = ProjectedPolygons.reproject(projectedPolygons, layer.metadata.crs);

    // Group all tiles by geometry and mask them with that geometry.
    // Key: MultiPolygon, Value: One tile for each date (combined with the polygon's extent and SpaceTimeKey).
    val processes = new OpenEOProcesses()
    val groupedAndMaskedRdd: RDD[(MultiPolygon, Iterable[(Extent, Long, MultibandTile)])] =
      processes.groupAndMaskByGeometry(layer, projectedPolygonsNativeCRS, maskValue)

    val resultkeyedByTemporalExtent: RDD[(TemporalProjectedExtent, MultibandTile)] = groupedAndMaskedRdd.mapPartitions(iter => {
      // TODO: Do one allocateDirect for every partition.
      iter.flatMap(tuple => {
        val tiles: Iterable[(Extent, Long, MultibandTile)] = tuple._2

        // Sort tiles by date.
        val sortedtiles = tiles.toList.sortBy(_._2)
        val dates: List[Long] = sortedtiles.map(_._2)
        val multibandTiles: Seq[MultibandTile] = sortedtiles.map(_._3)

        // Initialize spatial extent.
        val tileRows = multibandTiles.head.bands(0).rows
        val tileCols = multibandTiles.head.bands(0).cols
        val tileShape = List(dates.size, multibandTiles.head.bandCount, tileRows, tileCols)
        val tileSize = tileRows * tileCols
        val multiDateMultiBandTileSize = dates.size *  multibandTiles.head.bandCount * tileSize
        val polygonExtent: Extent = sortedtiles.head._1
        val spatialExtent = SpatialExtent(
          polygonExtent.xmin, polygonExtent.ymin, polygonExtent.xmax, polygonExtent.ymax, tileCols, tileRows
        )

        val resultTiles = ListBuffer[(TemporalProjectedExtent, MultibandTile)]()
        val interp: SharedInterpreter = SharedInterpreterFactory.create()
        try {
          initInterpreter(interp)

          // Convert multi-band tiles to one DirectNDArray with shape (#dates, #bands, #y-cells, #x-cells).
          val buffer = ByteBuffer.allocateDirect(multiDateMultiBandTileSize * SIZE_OF_FLOAT).order(ByteOrder.nativeOrder()).asFloatBuffer()
          multibandTiles.foreach(_.bands.foreach(tile => {
            val tileFloats: Array[Float] =  tile.toArrayDouble.map(_.toFloat)
            buffer.put(tileFloats, 0, tileFloats.length)
          }))
          val directTile = new DirectNDArray[FloatBuffer](buffer, tileShape: _*)

          // Convert DirectNDArray to XarrayDatacube.
          setXarraydatacubeInPython(interp, directTile, tileShape, spatialExtent, bandNames, 0, 0, dates)
          // Convert context from jep.PyJMap to dict.
          setContextInPython(interp, context)

          // Execute the UDF in python.
          interp.exec("data = UdfData(proj={\"EPSG\": 900913}, datacube_list=[datacube], user_context=context)")
          interp.exec(code)
          interp.exec("result_cube = apply_datacube(data.get_datacube_list()[0], data.user_context)")

          // Convert the result back to a list of multi-band tiles.
          val resultDimensions = interp.getValue("result_cube.get_array().values.shape").asInstanceOf[java.util.List[Long]].asScala.toList.map(_.toInt)
          val resultCube = interp.getValue("result_cube.get_array().values")
          var resultBuffer: FloatBuffer = null
          resultCube match {
            case cube: DirectNDArray[FloatBuffer] =>
              // The datacube was modified inplace.
              resultBuffer = cube.getData
            case cube: NDArray[Array[Float]] =>
              // UDF created a new datacube.
              if (resultDimensions.length != 4) {
                throw new IllegalArgumentException((
                  "UDF returned a datacube that does not have dimensions (#dates, #bands, #rows, #cols). " +
                    "Actual dimensions: (%s).").format(resultDimensions.mkString(", "))
                )
              }
              val dtype = interp.getValue("str(result_cube.get_array().values.dtype)").asInstanceOf[String]
              checkOutputDtype(dtype)
              checkOutputSpatialDimensions(resultDimensions, tileRows, tileCols)
              resultBuffer = FloatBuffer.wrap(cube.getData)
          }

          // Note: xarray instants are in nanoseconds, divide by 10**6 for milliseconds.
          interp.exec("result_dates = result_cube.get_array().coords['t'].values.tolist()")
          val resultDates = interp
            .getValue("result_dates if isinstance(result_dates, list) else [result_dates]")
            .asInstanceOf[java.util.ArrayList[Long]].asScala.transform(l => (l / scala.math.pow(10,6)).longValue)

          // UDFs can add/remove bands or dates from the original datacube but not rows, cols.
          // ChunkPolygon UDFs cannot remove dimensions.
          val newNumberOfBands = resultDimensions(1)
          resultBuffer.rewind()
          for (resultDate <- resultDates) {
            val multibandTile = extractMultibandTileFromBuffer(resultBuffer, newNumberOfBands, tileRows, tileCols)
            val projectedExtent: ProjectedExtent = ProjectedExtent(polygonExtent, layer.metadata.crs)
            resultTiles += ((TemporalProjectedExtent(projectedExtent, resultDate), multibandTile))
          }
        } finally { if (interp != null) closeInterpreter(interp) }
        resultTiles
      })
    }, preservesPartitioning = true)

    val resultGroupedBySpaceTimeKey: MultibandTileLayerRDD[SpaceTimeKey] = resultkeyedByTemporalExtent.tileToLayout(layer.metadata)
    ContextRDD(resultGroupedBySpaceTimeKey, layer.metadata)
  }

  def runUserCode(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                  bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                  overlapX: Int = 0, overlapY: Int = 0
                 ): MultibandTileLayerRDD[SpaceTimeKey] = {
    // https://github.com/Open-EO/openeo-geotrellis-extensions/issues/266
    // This redirect function can be removed when ticket fully merged
    runUserCodeWithBands(code, layer, bandNames, context, overlapX, overlapY)._1
  }

  /**
   * Iterate over every spacetimekey/tile in layer, convert it into a (bands,y,x) datacube, and run the UDF.
   *
   * @return The resulting MultibandTileLayerRDD.
  */
  def runUserCodeWithBands(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                  bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                  overlapX: Int = 0, overlapY: Int = 0
                 ): (MultibandTileLayerRDD[SpaceTimeKey], util.ArrayList[String]) = {
    // TODO: Implement apply_timeseries, apply_hypercube.
    // Map a python function to every tile of the RDD.
    // Map will serialize + send partitions to worker nodes
    // Worker nodes will receive partitions in JVM
    //  * We can use JEP to start a python interpreter in JVM
    //  * Then transfer the partition from the JVM to the interpreter using JEP

    // TODO: AllocateDirect is an expensive operation, we should create one buffer for the entire partition
    // and then slice it!
    val sc = SparkContext.getOrCreate()


    val newLayout: Option[(LayoutDefinition, util.ArrayList[String])] = callApplyMetadata(code, layer, context, bandNames)
    val oldLayout = layer.metadata.layout

    val result: RDD[(SpaceTimeKey, MultibandTile)] = layer.mapPartitions(iter => {
      // TODO: Start an interpreter for every partition
      // TODO: Currently this fails because per tile processing cannot access the interpreter
      // TODO: This is because every tile in a partition is handled in a separate thread.
      iter.flatMap(key_and_tile => {
        val multiBandTile: MultibandTile = key_and_tile._2
        val tileRows = multiBandTile.bands(0).rows
        val tileCols = multiBandTile.bands(0).cols
        val tileShape = List(multiBandTile.bandCount, tileRows, tileCols)
        val tileSize = tileRows * tileCols
        val multiBandTileSize = multiBandTile.bandCount * tileSize

        var resultMultiBandTile = multiBandTile
        var newTileRows: Int = tileRows
        var newTileCols: Int = tileCols
        val interp = SharedInterpreterFactory.create()
        try {
          initInterpreter(interp)

          // Convert multiBandTile to DirectNDArray
          // Allocating a direct buffer is expensive.
          val buffer = ByteBuffer.allocateDirect(multiBandTileSize * SIZE_OF_FLOAT).order(ByteOrder.nativeOrder()).asFloatBuffer()
          multiBandTile.bands.foreach(tile => {
            val tileFloats: Array[Float] = tile.toArrayDouble.map(_.toFloat)
            buffer.put(tileFloats, 0, tileFloats.length)
          })
          val directTile = new DirectNDArray[FloatBuffer](buffer, tileShape: _*)

          // Setup the xarray datacube.
          val spatialExtent = createExtentFromSpatialKey(layer.metadata.layout, key_and_tile._1.spatialKey)
          setXarraydatacubeInPython(interp, directTile, tileShape, spatialExtent, bandNames, overlapX, overlapY)
          // Convert context from jep.PyJMap to python dict.
          setContextInPython(interp, context)

          // Execute the UDF in python.
          interp.exec("data = UdfData(proj={\"EPSG\": 900913}, datacube_list=[datacube], user_context=context)")
          interp.exec(code)
          interp.exec("result_cube = apply_datacube(data.get_datacube_list()[0], data.user_context)")

          // Convert the result back to a MultibandTile.
          val resultDimensions = interp.getValue("result_cube.get_array().values.shape").asInstanceOf[java.util.List[Long]].asScala.toList.map(_.toInt)
          val resultCube = interp.getValue("result_cube.get_array().values")
          val resultBuffer: FloatBuffer =
            resultCube match {
              case cube: DirectNDArray[FloatBuffer] =>
                // The datacube was modified inplace.
                cube.getData
              case cube: NDArray[Array[Float]] =>
                // UDF created a new datacube.
                if (resultDimensions.length < 2) {
                  throw new IllegalArgumentException((
                    "UDF returned a datacube that has less than 2 dimensions. " +
                      "Actual dimensions: (%s).").format(resultDimensions.mkString(", "))
                  )
                }
                if(newLayout.isEmpty)
                  checkOutputSpatialDimensions(resultDimensions, tileRows, tileCols)
                val dtype = interp.getValue("str(result_cube.get_array().values.dtype)").asInstanceOf[String]
                checkOutputDtype(dtype)
                FloatBuffer.wrap(cube.getData)
            }

          // TODO: This is how it is done in apply_tiles (python), check if this meets user requirements.
          val resultHasBandDimension = interp.getValue("'bands' in result_cube.get_array().dims").asInstanceOf[Boolean]
          newTileRows = resultDimensions(resultDimensions.length - 2)
          newTileCols = resultDimensions.last

          var newNumberOfBands = 1
          if (resultHasBandDimension) {
            newNumberOfBands = interp
              .getValue("result_cube.get_array().coords['bands'].values.size")
              .asInstanceOf[Long].toInt
          }
          resultBuffer.rewind()
          resultMultiBandTile = extractMultibandTileFromBuffer(resultBuffer, newNumberOfBands, newTileRows, newTileCols)
        } finally if (interp != null) closeInterpreter(interp)
        Some((key_and_tile._1, resultMultiBandTile))
      })
    }, preservesPartitioning = newLayout.isEmpty)

    if (newLayout.isDefined) {
      return (ContextRDD(result, layer.metadata.copy(layout = newLayout.get._1)), newLayout.get._2)
    }
    (ContextRDD(result, layer.metadata), bandNames)
  }


  def runUserCodeSpatioTemporal(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                                bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                                overlapX: Int = 0, overlapY: Int = 0
                               ): MultibandTileLayerRDD[SpaceTimeKey] = {
    // https://github.com/Open-EO/openeo-geotrellis-extensions/issues/266
    // This redirect function can be removed when ticket fully merged
    runUserCodeSpatioTemporalWithBands(code, layer, bandNames, context, overlapX, overlapY)._1
  }

  /**
   * First groups by SpatialKey, so every key has a list of dates/tiles.
   * Then iterate over every SpatialKey, convert it into a (t,bands,y,x) datacube, and run the UDF.
   *
   * @return The resulting MultibandTileLayerRDD.
  */
  def runUserCodeSpatioTemporalWithBands(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                                bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                                overlapX: Int = 0, overlapY: Int = 0
                               ): (MultibandTileLayerRDD[SpaceTimeKey], util.ArrayList[String]) =
    runUserCodeSpatioTemporalWithBands(code, layer, bandNames, context, overlapX, overlapY, None, false)

  /**
   * Like `runUserCodeSpatioTemporalWithBands`, but instead of the full time dimension, the UDF gets the dates of
   * one temporal window at a time (e.g. for `apply_neighborhood` with a temporal size "P1M"),
   * see [[CalendarTemporalWindows]]. So the UDF runs once per (SpatialKey, temporal window), on a (t,bands,y,x) datacube.
   *
   * With a temporal overlap, the UDF also gets the dates in the overlap, but only its results within the window are kept.
   * Windows with only overlap data are skipped.
   *
   * The UDF results are labeled like in the Python runtime (`apply_tiles_spatiotemporal` in openeo-geopyspark-driver):
   *  - with the dates of their `t` dimension;
   *  - without `t` dimension: with the window start (the temporal dimension was reduced).
   *
   * With `squeezeSingleTimeStep`, windows with a single time step are passed to the UDF as a (bands,y,x) datacube,
   * without temporal dimension but with the date in its `t` attribute. A result without `t` dimension is then labeled
   * with that date (e.g. for "P1D", to stay backwards compatible for daily data, see Open-EO/openeo-geopyspark-driver#2066).
   *
   * The windows are `[anchor + i * size, anchor + (i+1) * size)` for every (also negative) `i`, so every date of
   * `layer` is in a window, also outside the time range of its metadata. Sizes and overlaps are durations of calendar
   * months plus a fixed part in microseconds (e.g. 13 months and 1 day for "P1Y1M1D").
   *
   * @param code                  Python UDF code, defining `apply_datacube(cube, context)`.
   * @param layer                 Input layer.
   * @param bandNames             Band names (labels of the `bands` dimension of the UDF datacube).
   * @param context               UDF context (passed as `context` to `apply_datacube`).
   * @param overlapX              The number of overlapping pixels in the x-direction (included in the tiles of `layer`).
   * @param overlapY              The number of overlapping pixels in the y-direction (included in the tiles of `layer`).
   * @param windowAnchor          Start of window 0 in microseconds since the epoch (1970-01-01T00:00:00Z, UTC),
   *                              e.g. the first day of a month for "P1M".
   * @param windowSizeMonths      Calendar months of the window size.
   * @param windowSizeMicros      Fixed part of the window size in microseconds.
   * @param overlapMonths         Calendar months of the temporal overlap (0 without overlap).
   * @param overlapMicros         Fixed part of the temporal overlap in microseconds (0 without overlap).
   * @param squeezeSingleTimeStep Pass windows with a single time step to the UDF without temporal dimension (see above).
   * @return The resulting MultibandTileLayerRDD (keyed by the dates of the UDF results) and its band names.
   */
  def runUserCodeSpatioTemporalWindowsWithBands(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                                                bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                                                overlapX: Int, overlapY: Int,
                                                windowAnchor: Long, windowSizeMonths: Int, windowSizeMicros: Long,
                                                overlapMonths: Int, overlapMicros: Long, squeezeSingleTimeStep: Boolean
                                               ): (MultibandTileLayerRDD[SpaceTimeKey], util.ArrayList[String]) = {
    val temporalWindows = new CalendarTemporalWindows(
      windowAnchor, windowSizeMonths, windowSizeMicros, overlapMonths, overlapMicros
    )
    logger.info(s"Running UDF in $temporalWindows (squeezeSingleTimeStep=$squeezeSingleTimeStep)")
    runUserCodeSpatioTemporalWithBands(
      code, layer, bandNames, context, overlapX, overlapY, Some(temporalWindows), squeezeSingleTimeStep
    )
  }

  /**
   * Deprecated: like the above, but with `n` explicit windows (see [[ExplicitTemporalWindows]]), so every date of
   * `layer` must be in at least one (extended) window, otherwise evaluating the result fails with an
   * `IllegalArgumentException`. Kept until openeo-geopyspark-driver uses the variant with calendar windows.
   *
   * The window parameters are instants in milliseconds since the epoch (1970-01-01T00:00:00Z, UTC),
   * like `SpaceTimeKey.instant`. They come from Python (Py4J), so their elements are `java.lang.Integer` or `java.lang.Long`.
   *
   * @param windowBounds          `n + 1` strictly increasing window bounds: window `i` covers
   *                              `[windowBounds(i), windowBounds(i+1))`, e.g. the first instant of every month for "P1M".
   * @param extendedWindowStarts  `n` inclusive window starts including the overlap: `windowBounds(i)` minus the temporal
   *                              overlap (equal to `windowBounds(i)` without overlap).
   * @param extendedWindowEnds    `n` exclusive window ends including the overlap: `windowBounds(i+1)` plus the temporal
   *                              overlap (equal to `windowBounds(i+1)` without overlap).
   */
  def runUserCodeSpatioTemporalWindowsWithBands(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                                                bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                                                overlapX: Int, overlapY: Int,
                                                windowBounds: util.List[_], extendedWindowStarts: util.List[_],
                                                extendedWindowEnds: util.List[_], squeezeSingleTimeStep: Boolean
                                               ): (MultibandTileLayerRDD[SpaceTimeKey], util.ArrayList[String]) = {
    val temporalWindows = ExplicitTemporalWindows(windowBounds, extendedWindowStarts, extendedWindowEnds)
    logger.info(s"Running UDF in $temporalWindows (squeezeSingleTimeStep=$squeezeSingleTimeStep)")
    runUserCodeSpatioTemporalWithBands(
      code, layer, bandNames, context, overlapX, overlapY, Some(temporalWindows), squeezeSingleTimeStep
    )
  }

  /**
   * Shared implementation of `runUserCodeSpatioTemporalWithBands` and `runUserCodeSpatioTemporalWindowsWithBands`.
   *
   * A UDF result without `t` dimension is labeled with the window start, or with [[ReducedTimeInstant]]
   * for the full time dimension (like the Python runtime).
   *
   * @param temporalWindows       Temporal windows to run the UDF in, or `None` to run it on the full time dimension.
   * @param squeezeSingleTimeStep Pass groups with a single time step to the UDF without temporal dimension.
   */
  private def runUserCodeSpatioTemporalWithBands(code: String, layer: MultibandTileLayerRDD[SpaceTimeKey],
                                                 bandNames: util.ArrayList[String], context: util.HashMap[String, Any],
                                                 overlapX: Int, overlapY: Int, temporalWindows: Option[TemporalWindows],
                                                 squeezeSingleTimeStep: Boolean
                                                ): (MultibandTileLayerRDD[SpaceTimeKey], util.ArrayList[String]) = {
    // First group by (SpatialKey, temporal window index); the index is always 0 without temporalWindows.
    val bounds: KeyBounds[SpaceTimeKey] = layer.metadata.bounds.get
    val rows = bounds.maxKey.row - bounds.minKey.row + 1
    val partitions = (bounds.maxKey.col - bounds.minKey.col + 1) * rows

    val partitioner = new SpatialKeyPartitioner(partitions, rows, bounds.minKey.col, bounds.minKey.row)
    val spatiallyGrouped: RDD[((SpatialKey, Long), Iterable[(SpaceTimeKey, MultibandTile)])] = layer.flatMap(t => {
      val key: SpaceTimeKey = t._1
      val value: MultibandTile = t._2
      val windows: Seq[Long] = temporalWindows match {
        case None => Seq(0L)
        case Some(tw) =>
          val indices = tw.indices(key.instant)
          if (indices.isEmpty) throw new IllegalArgumentException(s"Instant ${key.time} is outside $tw")
          indices
      }
      windows.map(window => ((key.spatialKey, window), (key, value)))
    }).groupByKey(partitioner=partitioner)

    // Then run the UDF for every SpatialKey (and temporal window). Each key is a (t,bands,y,x) datacube.
    val newLayout: Option[(LayoutDefinition, util.ArrayList[String])] = callApplyMetadata(code, layer, context, bandNames)

    val result: RDD[(SpaceTimeKey, MultibandTile)] = spatiallyGrouped.mapPartitions((iter: Iterator[((SpatialKey, Long), Iterable[(SpaceTimeKey, MultibandTile)])]) => {
      iter.flatMap((groupedBySpatialKey: ((SpatialKey, Long), Iterable[(SpaceTimeKey, MultibandTile)])) => {
        val (spatialKey, window) = groupedBySpatialKey._1
        val tiles = groupedBySpatialKey._2

        // Sort tiles by date.
        val sortedtiles = tiles.toList.sortBy(_._1.instant)
        if (temporalWindows.exists(tw => !sortedtiles.exists(t => tw.contains(window, t._1.instant)))) {
          // Only overlap data, nothing to output for this window.
          Nil
        } else {
          val dates: List[Long] = sortedtiles.map(_._1.instant)
          val multibandTiles: Seq[MultibandTile] = sortedtiles.map(_._2)
          val squeeze = squeezeSingleTimeStep && dates.size == 1

          // Initialize spatial extent.
          // Only UDFs with DataSet as input use bands with different resolution, so we do not need to worry about it here.
          val spatialExtent = createExtentFromSpatialKey(layer.metadata.layout, spatialKey)

          val tileRows: Int = multibandTiles.head.bands(0).rows
          val tileCols: Int = multibandTiles.head.bands(0).cols
          val tileShape =
            if (squeeze) List(multibandTiles.head.bandCount, tileRows, tileCols)
            else List(dates.size, multibandTiles.head.bandCount, tileRows, tileCols)
          val tileSize = tileRows * tileCols
          val multiDateMultiBandTileSize = dates.size *  multibandTiles.head.bandCount * tileSize

          var newTileRows: Int = tileRows
          var newTileCols: Int = tileCols
          val resultTiles = ListBuffer[(SpaceTimeKey, MultibandTile)]()
          val interp: SharedInterpreter = SharedInterpreterFactory.create()
          try {
            initInterpreter(interp)

            // Convert multi-band tiles to one DirectNDArray with shape (#dates, #bands, #y-cells, #x-cells).
            val buffer = ByteBuffer.allocateDirect(multiDateMultiBandTileSize * SIZE_OF_FLOAT).order(ByteOrder.nativeOrder()).asFloatBuffer()
            multibandTiles.foreach(_.bands.foreach(tile => {
              val tileFloats: Array[Float] =  tile.toArrayDouble.map(_.toFloat)
              buffer.put(tileFloats, 0, tileFloats.length)
            }))
            val directTile = new DirectNDArray[FloatBuffer](buffer, tileShape: _*)

            // Convert DirectNDArray to XarrayDatacube with shape (t,bands,y,x), or (bands,y,x) if squeezed.
            setXarraydatacubeInPython(interp, directTile, tileShape, spatialExtent, bandNames, overlapX, overlapY, dates)
            if (squeeze) {
              // Like the Python runtime: the date of the single time step as `t` attribute.
              interp.exec("datacube.get_array().attrs = dict(t=datetime.datetime.utcfromtimestamp(start_times[0] / 1000))")
            }
            // Convert context from jep.PyJMap to dict.
            setContextInPython(interp, context)

            // Execute the UDF in python.
            interp.exec("data = UdfData(proj={\"EPSG\": 900913}, datacube_list=[datacube], user_context=context)")
            interp.exec(code)
            interp.exec("result_cube = apply_datacube(data.get_datacube_list()[0], data.user_context)")

            // Like the Python runtime: order the result dimensions as (t,bands,y,x), or (bands,y,x) without `t`.
            interp.exec(
              """
                |result_array = result_cube.get_array()
                |result_has_time = 't' in result_array.dims
                |if set(result_array.dims) <= {'t', 'bands', 'y', 'x'}:
                |    result_dims = tuple(d for d in ('t', 'bands', 'y', 'x') if d in result_array.dims)
                |    if result_array.dims != result_dims:
                |        result_array = result_array.transpose(*result_dims)
                |""".stripMargin)
            val resultHasTime = interp.getValue("result_has_time").asInstanceOf[Boolean]

            // Convert the result back to a list of multi-band tiles.
            val resultDimensions = interp.getValue("result_array.values.shape").asInstanceOf[java.util.List[Long]].asScala.toList.map(_.toInt)
            val resultCube = interp.getValue("result_array.values")
            var resultBuffer: FloatBuffer = null
            resultCube match {
              case cube: DirectNDArray[FloatBuffer] =>
                // The datacube was modified inplace.
                resultBuffer = cube.getData
              case cube: NDArray[Array[Float]] =>
                // UDF created a new datacube.
                val expectedDimensions = if (resultHasTime) 3 to 4 else 2 to 3
                if (!expectedDimensions.contains(resultDimensions.length)) {
                  throw new IllegalArgumentException((
                    "UDF returned a datacube that does not have dimensions (#dates, #bands, #rows, #cols) " +
                      "or (#bands, #rows, #cols). Actual dimensions: (%s).").format(resultDimensions.mkString(", "))
                  )
                }
                val dtype = interp.getValue("str(result_array.values.dtype)").asInstanceOf[String]
                checkOutputDtype(dtype)
                if(newLayout.isEmpty)
                  checkOutputSpatialDimensions(resultDimensions, tileRows, tileCols)
                resultBuffer = FloatBuffer.wrap(cube.getData)
            }

            val resultDates: Seq[Long] =
              if (resultHasTime) {
                // Note: xarray instants are in nanoseconds, divide by 10**6 for milliseconds.
                interp.exec("result_dates = result_array.coords['t'].values.tolist()")
                interp
                  .getValue("result_dates if isinstance(result_dates, list) else [result_dates]")
                  .asInstanceOf[java.util.ArrayList[Long]].asScala.toList.map(l => (l / scala.math.pow(10,6)).longValue)
              } else if (squeeze) {
                dates
              } else {
                // The temporal dimension was reduced: label with the window start.
                Seq(temporalWindows.map(_.start(window)).getOrElse(ReducedTimeInstant))
              }

            // UDFs can add/remove bands or dates from the original datacube but not rows, cols.
            val bandsDimensionIndex = if (resultHasTime) 1 else 0
            val newNumberOfBands =
              if (resultDimensions.length - bandsDimensionIndex == 3) resultDimensions(bandsDimensionIndex) else 1
            newTileRows = resultDimensions(resultDimensions.length - 2)
            newTileCols = resultDimensions.last
            resultBuffer.rewind()
            for (resultDate: Long <- resultDates) {
              val multibandTile = extractMultibandTileFromBuffer(resultBuffer, newNumberOfBands, newTileRows, newTileCols)
              // Drop the overlap (also present in the neighbouring windows).
              if (temporalWindows.forall(tw => !tw.hasOverlap || tw.contains(window, resultDate))) {
                val spaceTimeKey: SpaceTimeKey = SpaceTimeKey(spatialKey.col, spatialKey.row, resultDate)
                resultTiles += ((spaceTimeKey, multibandTile))
              }
            }
          } finally { if (interp != null) closeInterpreter(interp) }
          resultTiles
        }
      })
    }, preservesPartitioning = newLayout.isEmpty)

    if (newLayout.isDefined) {
      val newLayoutVal = newLayout.get._1
      val newBounds: TileBounds = newLayoutVal.mapTransform(newLayoutVal.extent)
      val oldBounds = layer.metadata.bounds
      val minSTK = SpaceTimeKey(newBounds.colMin, newBounds.rowMin, oldBounds.get.minKey.instant)
      val maxSTK = SpaceTimeKey(newBounds.colMax, newBounds.rowMax, oldBounds.get.maxKey.instant)
      return (ContextRDD(result, layer.metadata.copy(layout=newLayoutVal, bounds=Bounds(minSTK, maxSTK))), newLayout.get._2)  // TODO: Update extent
    }
    (ContextRDD(result, layer.metadata), bandNames)
  }

  val DEFAULT_MAX_MEMORY_BYTES = 1024L * 1024L * 1024L

  /** Label of UDF results without temporal dimension for the full time dimension (2020-01-01T00:00:00Z, like the Python runtime). */
  val ReducedTimeInstant: Long = 1577836800000L
}
