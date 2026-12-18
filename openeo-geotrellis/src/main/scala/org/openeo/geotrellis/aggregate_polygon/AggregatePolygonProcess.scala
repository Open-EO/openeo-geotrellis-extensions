package org.openeo.geotrellis.aggregate_polygon

import geotrellis.layer.{LayoutDefinition, Metadata, SpaceTimeKey, SpatialKey, TemporalKey}
import geotrellis.proj4.CRS
import geotrellis.raster
import geotrellis.raster._
import geotrellis.spark._
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.vector._
import org.apache.spark.SparkContext
import org.apache.spark.rdd._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, Row, SaveMode, SparkSession}
import org.openeo.geotrellis.OpenEOProcesses
import org.openeo.geotrellis.aggregate_polygon.intern.PixelRateValidator.exceedsTreshold
import org.openeo.geotrellis.aggregate_polygon.intern._
import org.openeo.geotrellis.creo.CreoS3Utils
import org.openeo.geotrellis.layers.LayerProvider
import org.openeo.geotrelliscommon.DatacubeSupport
import org.slf4j.LoggerFactory
import spire.syntax.cfor.cfor

import java.nio.file.Paths
import java.time.ZonedDateTime
import java.time.temporal.ChronoUnit.DAYS
import scala.collection.mutable.ListBuffer
import scala.collection.parallel.CollectionConverters._

object AggregatePolygonProcess {

  private val logger = LoggerFactory.getLogger(classOf[AggregatePolygonProcess])

  private type PolygonsWithIndexMapping = (Seq[MultiPolygon], Seq[Set[Int]])

  def checkTileBandCount(tileBandCount:Int, expectedBandCount:Int): Int = {
    // Note: EmptyMultibandTiles can have a bandCount of 0.
    val bands = if (tileBandCount == 0) expectedBandCount else tileBandCount
    if (bands != expectedBandCount) {
      throw new IllegalArgumentException(s"Invalid band count, actual: $tileBandCount, expected: $expectedBandCount")
    }
    return bands
  }
}

class AggregatePolygonProcess {
  import AggregatePolygonProcess._

  def computeAverageTimeSeries(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: Array[MultiPolygon], crs: CRS, startDate: ZonedDateTime, endDate: ZonedDateTime, statisticsCallback: StatisticsCallback[_ >: Seq[MeanResult]], cancellationContext: CancellationContext, sc: SparkContext): Unit = {


    val extent = sc.parallelize(polygons.toIndexedSeq).map(_.extent).reduce(_.combine(_))
    val boundingBox = ProjectedExtent(extent, crs)
    val exceeds = exceedsTreshold(boundingBox, datacube.metadata, sc)

    val splitPolygons =
      try {
        Some(splitOverlappingPolygons(polygons.toIndexedSeq))
      } catch {
        case _: Throwable => None
      }

    if (exceeds && splitPolygons.isDefined) {
      if(!datacube.partitioner.isEmpty && datacube.partitioner.get.isInstanceOf[SpacePartitioner[_]]) {
        println("Large number of pixels requested, we can use an optimized implementation.")
        //Use optimized implementation for space partitioner
        sc.setJobDescription("Avg timeseries: " + polygons.length + " from: " + startDate + " to: " + endDate + " using SpacePartitioner")
        computeMultibandCollectionTimeSeries(datacube, splitPolygons.get, crs, startDate, endDate, statisticsCallback, sc, cancellationContext)
      } else{
        println("Large numbers of pixels found, we will run one job per date, that computes aggregate values for all polygons.")
        sc.setJobDescription("Avg timeseries: " + polygons.length + " from: " + startDate + " to: " + endDate + " using one Spark job per date!")
        org.openeo.geotrellis.aggregate_polygon.intern.computeMultibandCollectionTimeSeries(datacube, splitPolygons.get, crs, startDate, endDate, statisticsCallback, cancellationContext, sc)
      }
    } else {
      println("The number of pixels in your request is below the threshold, we'll compute the timeseries for each polygon separately.")
      val sparkPool = sc.getLocalProperty("spark.scheduler.pool")
      val results: Array[Map[TemporalKey, Array[MeanResult]]] = org.openeo.geotrellis.aggregate_polygon.intern.computeAverageTimeSeries(datacube, polygons, crs, startDate, endDate,  sc).par.flatMap { rdd =>
        if (!cancellationContext.canceled) {
          sc.setJobGroup(cancellationContext.id, cancellationContext.description, interruptOnCancel = true)
          sc.setLocalProperty("spark.scheduler.pool", sparkPool)

          try {
            Some(rdd.collect().toMap)
          } finally {
            sc.clearJobGroup()
            sc.setLocalProperty("spark.scheduler.pool", null)
          }
        } else None
      }.toArray

      val dates = for (d <- 0 to DAYS.between(startDate, endDate).toInt) yield startDate.plusDays(d)

      dates.foreach(d => statisticsCallback.onComputed(d, {
        val maybeResultses: Array[Option[Array[MeanResult]]] = results.map(_.get(d))
        val converted: Seq[Seq[_ <: MeanResult]] = maybeResultses.toIndexedSeq.map {
          case Some(r) =>r.map{meanResult => new MeanResult(meanResult.sum, meanResult.valid, meanResult.total,Option.empty,Option.empty)}.toSeq
          case None => Seq.empty
        }
        converted
      }))

      statisticsCallback.onCompleted()
    }
  }

  def aggregateSpatialForGeometry(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], geometries: Seq[Geometry], crs: CRS, bandCount:Int, outputPath:String): Unit =
    aggregateSpatialForGeometry(scriptBuilder, datacube, geometries, crs, bandCount, AggregateOutputOptions(outputPath))

  def aggregateSpatialForGeometry(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], geometries: Seq[Geometry], crs: CRS, bandCount:Int, outputOptions: AggregateOutputOptions): Unit =
    aggregateSpatialForGeometryWith(datacube, geometries, crs, bandCount) { (pixelRDD, cellType, maybeLabels) =>
      aggregateByDateAndPolygon(pixelRDD, scriptBuilder, bandCount, cellType, outputOptions, maybeLabels)
    }

  /**
   * In-memory variant: the (small) result is collected on the driver and returned as a local DataFrame
   * (columns: date, feature_index, one column per band/statistic), so no output files are needed.
   */
  def aggregateSpatialForGeometryInMemory(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], geometries: Seq[Geometry], crs: CRS, bandCount:Int): DataFrame =
    aggregateSpatialForGeometryWith(datacube, geometries, crs, bandCount) { (pixelRDD, cellType, maybeLabels) =>
      val aggregated = aggregateByDateAndPolygonDataFrame(pixelRDD, scriptBuilder, bandCount, cellType, maybeLabels)
      aggregated.sparkSession.createDataFrame(aggregated.collectAsList(), aggregated.schema)
    }

  private def aggregateSpatialForGeometryWith[R](datacube : MultibandTileLayerRDD[SpaceTimeKey], geometries: Seq[Geometry], crs: CRS, bandCount:Int)
                                              (finish: (RDD[Row], CellType, Option[Seq[String]]) => R): R = {
    val sc = datacube.sparkContext

    // each polygon becomes a feature with a value that's equal to its position in the array
    val indexedFeatures = geometries
      .map(_.reproject(crs, datacube.metadata.crs))
      .zipWithIndex
      .map { case (geom, index) => Feature(geom, index) }

    val geometryRDD = sc.parallelize(indexedFeatures).clipToGrid(datacube.metadata).groupByKey()
    // Use leftJoinSpacetimeSpatial instead of instantiating SpatialToSpacetimeJoinRdd directly:
    // it dispatches to the correct join strategy for whichever SpacePartitioner variant (plain,
    // ByTile, sparse-with-known-keys, ...) the datacube happens to use, which the raw
    // SpatialToSpacetimeJoinRdd fallback does not handle correctly in all cases.
    val combinedRDD = new OpenEOProcesses().leftJoinSpacetimeSpatial(datacube, geometryRDD, leftOuterJoin = false)

    val pixelRDD: RDD[Row] = combinedRDD.flatMap {
      case (key: SpaceTimeKey, (tile: MultibandTile, Some(geoms: Iterable[Feature[Geometry,Int]]))) => {
        val result: ListBuffer[Row] = ListBuffer()
        val bands = checkTileBandCount(tile.bandCount, bandCount)

        val options = raster.RasterizerOptions.DEFAULT


        val date = java.sql.Timestamp.from(key.time.toInstant)
        val re = RasterExtent(tile, datacube.metadata.keyToExtent(key))
        val bandsValues: Array[Object] = Array.ofDim[Object](bands)
        for (g: Feature[Geometry, Int] <- geoms) {
          if (tile.cellType.isFloatingPoint) {
            g.geom.foreach(re, options)({ (col: Int, row: Int) =>
              cfor(0)(_ < bands, _ + 1) { band =>
                val v = tile.band(band).getDouble(col, row)
                if(v.isNaN) {
                  bandsValues(band) = null
                }else{
                  bandsValues(band) = v.asInstanceOf[Object]
                }
              }
              result.append(Row.fromSeq(Seq(date, g.data) ++ bandsValues.toSeq))
            })
          } else {
            g.geom.foreach(re, options)({ (col: Int, row: Int) =>
              cfor(0)(_ < bands, _ + 1) { band =>
                val v = tile.band(band).get(col, row)
                if(v == NODATA) {
                  bandsValues(band) = null
                }else{
                  bandsValues(band) = v.asInstanceOf[Object]
                }
              }
              result.append(Row.fromSeq(Seq(date, g.data) ++ bandsValues.toSeq))
            })
          }
        }
        result
      }
      case (_, (_, None)) => Seq.empty
    }
    val cellType = datacube.metadata.cellType
    val maybeLabels = DatacubeSupport.maybeBandLabels(datacube)
    finish(pixelRDD, cellType, maybeLabels)
  }

  def aggregateSpatialForGeometryWithSpatialCube(scriptBuilder: SparkAggregateScriptBuilder,
                                                 datacube: MultibandTileLayerRDD[SpatialKey], geometries: Seq[Geometry],
                                                 crs: CRS, bandCount: Int, outputPath: String): Unit =
    aggregateSpatialForGeometryWithSpatialCube(scriptBuilder, datacube, geometries, crs, bandCount, AggregateOutputOptions(outputPath))

  def aggregateSpatialForGeometryWithSpatialCube(scriptBuilder: SparkAggregateScriptBuilder,
                                                 datacube: MultibandTileLayerRDD[SpatialKey], geometries: Seq[Geometry],
                                                 crs: CRS, bandCount: Int, outputOptions: AggregateOutputOptions): Unit = {
    val dataframe = aggregateSpatialForGeometryWithSpatialCubeDataFrame(scriptBuilder, datacube, geometries, crs, bandCount)
    outputOptions.write(dataframe)

    if (outputOptions.filesystem == AggregateOutputOptions.FILE) {
      CreoS3Utils.waitTillPathAvailable(Paths.get(outputOptions.path).resolve("_SUCCESS").toString)
    }
  }

  /**
   * In-memory variant: the (small) result is collected on the driver and returned as a local DataFrame
   * (columns: feature_index, one column per band/statistic), so no output files are needed.
   */
  def aggregateSpatialForGeometryWithSpatialCubeInMemory(scriptBuilder: SparkAggregateScriptBuilder,
                                                         datacube: MultibandTileLayerRDD[SpatialKey], geometries: Seq[Geometry],
                                                         crs: CRS, bandCount: Int): DataFrame = {
    val aggregated = aggregateSpatialForGeometryWithSpatialCubeDataFrame(scriptBuilder, datacube, geometries, crs, bandCount)
    aggregated.sparkSession.createDataFrame(aggregated.collectAsList(), aggregated.schema)
  }

  private def aggregateSpatialForGeometryWithSpatialCubeDataFrame(scriptBuilder: SparkAggregateScriptBuilder,
                                                                  datacube: MultibandTileLayerRDD[SpatialKey], geometries: Seq[Geometry],
                                                                  crs: CRS, bandCount: Int): DataFrame = {
    val sc = datacube.sparkContext

    // each polygon becomes a feature with a value that's equal to its position in the array
    val indexedFeatures = geometries
      .map(_.reproject(crs, datacube.metadata.crs))
      .zipWithIndex
      .map { case (geom, index) => Feature(geom, index) }

    val geometryRDD = sc.parallelize(indexedFeatures).clipToGrid(datacube.metadata).groupByKey()
    val combinedRDD = datacube.join(geometryRDD)

    val pixelRDD: RDD[Row] = combinedRDD.flatMap {
      case (key: SpatialKey, (tile: MultibandTile, geoms: Iterable[Feature[Geometry, Int]])) =>
        val result: ListBuffer[Row] = ListBuffer()
        val bands = checkTileBandCount(tile.bandCount, bandCount)

        val options = raster.RasterizerOptions.DEFAULT

        val re = RasterExtent(tile, datacube.metadata.keyToExtent(key))
        val bandsValues: Array[Object] = Array.ofDim[Object](bands)
        for (g: Feature[Geometry, Int] <- geoms) {
          if (tile.cellType.isFloatingPoint) {
            g.geom.foreach(re, options)({ (col: Int, row: Int) =>
              cfor(0)(_ < bands, _ + 1) { band =>
                val v = tile.band(band).getDouble(col, row)
                if(v.isNaN) {
                  bandsValues(band) = null
                }else{
                  bandsValues(band) = v.asInstanceOf[Object]
                }
              }
              result.append(Row.fromSeq(Seq( g.data) ++ bandsValues.toSeq))
            })
          } else {
            g.geom.foreach(re, options)({ (col: Int, row: Int) =>
              cfor(0)(_ < bands, _ + 1) { band =>
                val v = tile.band(band).get(col, row)
                if(v == NODATA) {
                  bandsValues(band) = null
                }else{
                  bandsValues(band) = v.asInstanceOf[Object]
                }
              }
              result.append(Row.fromSeq(Seq( g.data) ++ bandsValues.toSeq))
            })
          }
        }
        result
    }
    val maybeLabels = DatacubeSupport.maybeBandLabels(datacube)
    val cellType = datacube.metadata.cellType
    aggregateByPolygonDataFrame(pixelRDD, scriptBuilder, bandCount, cellType, maybeLabels)
  }

  private def aggregateByPolygonDataFrame(pixelRDD: RDD[Row], scriptBuilder: SparkAggregateScriptBuilder, bandCount: Int, cellType: CellType, maybeBandLabels: Option[Seq[String]] = Option.empty[Seq[String]]): DataFrame = {
    val session = SparkSession.builder().config(pixelRDD.sparkContext.getConf).getOrCreate()
    val dataType = if (cellType.isFloatingPoint) DoubleType else IntegerType

    val bandColumns = maybeBandLabels.getOrElse ( (0 until bandCount).map(b => f"band_$b") )
    val bandStructs = bandColumns.map(StructField(_, dataType, nullable = true))

    val schema = StructType(Seq(StructField("feature_index", IntegerType, nullable = true)) ++ bandStructs)
    val dataframe = session.createDataFrame(pixelRDD, schema)

    val builder = scriptBuilder.generateFunction()
    val expressionCols: Seq[Column] = bandColumns.flatMap(col => builder(dataframe.col(col), col))
    val renamedCols =
      if(maybeBandLabels.map(_.size).getOrElse(0) == expressionCols.size) {
        expressionCols.zip(maybeBandLabels.get).map(t => t._1.as(t._2))
      }else{
        expressionCols
      }
    dataframe.groupBy("feature_index").agg(renamedCols.head, renamedCols.tail: _*)
  }

  def aggregateSpatialGeneric(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, bandCount:Int, outputPath:String): Unit =
    aggregateSpatialGeneric(scriptBuilder, datacube, polygonsWithIndexMapping, crs, bandCount, AggregateOutputOptions(outputPath))

  def aggregateSpatialGeneric(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, bandCount:Int, outputOptions: AggregateOutputOptions): Unit =
    aggregateSpatialGenericWith(scriptBuilder, datacube, polygonsWithIndexMapping, crs, bandCount) { (pixelRDD, cellType, maybeLabels) =>
      aggregateByDateAndPolygon(pixelRDD, scriptBuilder, bandCount, cellType, outputOptions, maybeLabels)
    }

  /**
   * Aggregates in memory: the (small) result is collected on the driver and returned as a local DataFrame
   * (columns: date, feature_index, one column per band/statistic), so no output files are needed.
   */
  def aggregateSpatialGenericInMemory(scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, bandCount:Int): DataFrame =
    aggregateSpatialGenericWith(scriptBuilder, datacube, polygonsWithIndexMapping, crs, bandCount) { (pixelRDD, cellType, maybeLabels) =>
      val aggregated = aggregateByDateAndPolygonDataFrame(pixelRDD, scriptBuilder, bandCount, cellType, maybeLabels)
      val session = aggregated.sparkSession
      session.createDataFrame(aggregated.collectAsList(), aggregated.schema)
    }

  /**
   * Local empty DataFrame with the exact aggregated schema (date, feature_index, band/statistic columns),
   * for empty or all-empty input polygon sets.
   */
  def emptyAggregateSpatialDataFrame(scriptBuilder: SparkAggregateScriptBuilder,
                                     datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                     bandCount: Int): DataFrame = {
    val sc = datacube.sparkContext
    val aggregated = aggregateByDateAndPolygonDataFrame(
      sc.emptyRDD[Row], scriptBuilder, bandCount, datacube.metadata.cellType, DatacubeSupport.maybeBandLabels(datacube)
    )
    aggregated.sparkSession.createDataFrame(java.util.Collections.emptyList[Row](), aggregated.schema)
  }

  /**
   * Write an empty result (with schema header and `_SUCCESS` marker) so callers (including distributed fetches)
   * observe a completed empty output immediately instead of waiting for missing files.
   */
  def writeEmptyAggregateSpatial(scriptBuilder: SparkAggregateScriptBuilder,
                                 datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                 bandCount: Int,
                                 outputOptions: AggregateOutputOptions): Unit = {
    outputOptions.write(emptyAggregateSpatialDataFrame(scriptBuilder, datacube, bandCount))
    if (outputOptions.filesystem == AggregateOutputOptions.FILE) {
      CreoS3Utils.waitTillPathAvailable(Paths.get(outputOptions.path).resolve("_SUCCESS").toString)
    }
  }

  private def aggregateSpatialGenericWith[R](scriptBuilder:SparkAggregateScriptBuilder, datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, bandCount:Int)
                                         (finish: (RDD[Row], CellType, Option[Seq[String]]) => R): R = {
    import org.apache.spark.storage.StorageLevel._

    val (polygons, indexMapping) = polygonsWithIndexMapping

    var index = -1
    val invertedMapping = indexMapping.flatMap { set =>
      index = index + 1
      set.map((_, index))
    }.groupBy { case (polygonIndex, _) => polygonIndex }
      .map { case (polygonIndex, entries) => (polygonIndex, entries.map { case (_, splitIndex) => splitIndex }) }
      .toList.sortBy { case (polygonIndex, _) => polygonIndex }
      .map { case (_, splitIndices) => splitIndices }
      .toArray

    // each polygon becomes a feature with a value that's equal to its position in the array
    val indexedFeatures = polygons
      .zipWithIndex
      .map { case (multiPolygon, index) => MultiPolygonFeature(multiPolygon, index.toDouble) }

    val sc = datacube.sparkContext

    val byIndexMask = LayerProvider.createMaskLayer(indexedFeatures, crs, datacube.metadata, sc)

    try {
      val polygonMappingBC = sc.broadcast(invertedMapping)
      val spatiallyPartitionedIndexMaskLayer: RDD[(SpatialKey, Tile)] with Metadata[LayoutDefinition] = ContextRDD(byIndexMask.persist(MEMORY_ONLY_2), byIndexMask.metadata)
      val combinedRDD = new OpenEOProcesses().leftJoinSpacetimeSpatial(datacube, spatiallyPartitionedIndexMaskLayer, leftOuterJoin = false)
      combinedRDD.name = "aggregate_spatial: datacube masked with geometries"
      val pixelRDD: RDD[Row] = combinedRDD.flatMap{
        case (key: SpaceTimeKey,( tile: MultibandTile,Some(zones: Tile))) => {
          val rows  = tile.rows
          val cols  = tile.cols
          val bands = checkTileBandCount(tile.bandCount, bandCount)

          val mapping = polygonMappingBC.value
          val date = java.sql.Timestamp.from(key.time.toInstant)
          val result: ListBuffer[Row] = ListBuffer()
          val bandsValues: Array[Object] = Array.ofDim[Object](bands)

          if(tile.cellType.isFloatingPoint){
            cfor(0)(_ < rows, _ + 1) { row =>
              cfor(0)(_ < cols, _ + 1) { col =>
                val z = zones.get(col, row)
                if(z>=0) {
                  cfor(0)(_ < bands, _ + 1) { band =>
                    val v = tile.band(band).getDouble(col, row)
                    if(v.isNaN) {
                      bandsValues(band) = null
                    }else{
                      bandsValues(band) = v.asInstanceOf[Object]
                    }
                  }
                  val indices = mapping(z)
                  indices.foreach(polygonIndex => result.append(Row.fromSeq(Seq(date, polygonIndex) ++ bandsValues.toSeq)))
                }
              }
            }
          }else{
            cfor(0)(_ < rows, _ + 1) { row =>
              cfor(0)(_ < cols, _ + 1) { col =>
                val z = zones.get(col, row)
                if(z>=0) {
                  cfor(0)(_ < bands, _ + 1) { band =>
                    val v = tile.band(band).get(col, row)
                    if(v == NODATA) {
                      bandsValues(band) = null
                    }else{
                      bandsValues(band) = v.asInstanceOf[Object]
                    }
                  }
                  val indices = mapping(z)
                  indices.foreach(polygonIndex => result.append(Row.fromSeq(Seq(date, polygonIndex) ++ bandsValues.toSeq)))
                }
              }
            }
          }


          result
        }
        case (_, (_, None)) => Seq.empty
      }
      val cellType = datacube.metadata.cellType
      val maybeLabels = DatacubeSupport.maybeBandLabels(datacube)
      pixelRDD.name = s"aggregate_spatial: all pixels by zone ${maybeLabels.map(_.mkString(",")).getOrElse("band labels unknown")} ${cellType.name}"
      finish(pixelRDD, cellType, maybeLabels)

    }finally{
      byIndexMask.unpersist()
    }
  }

  private def aggregateByDateAndPolygonDataFrame(pixelRDD: RDD[Row], scriptBuilder: SparkAggregateScriptBuilder, bandCount: Int, cellType: CellType, maybeBandLabels: Option[Seq[String]]): DataFrame = {
    val session = SparkSession.builder().config(pixelRDD.sparkContext.getConf).getOrCreate()
    val dataType =
      if (cellType.isFloatingPoint) {
        DoubleType
      } else {
        IntegerType
      }
    val bandColumns = maybeBandLabels.getOrElse ( (0 until bandCount).map(b => f"band_$b") )

    val bandStructs = bandColumns.map(StructField(_, dataType, true))

    val schema = StructType(Seq(StructField("date", TimestampType, true),
      StructField("feature_index", IntegerType, true),
    ) ++ bandStructs)
    val df = session.createDataFrame(pixelRDD, schema)

    val dataframe = df.withColumnRenamed(df.columns(0), "date").withColumnRenamed(df.columns(1), "feature_index")
    //val expressions = bandColumns.flatMap(col => Seq((col,"sum"),(col,"max"))).toMap
    //https://spark.apache.org/docs/3.2.0/sql-ref-null-semantics.html#built-in-aggregate
    //Seq(count(col.isNull),count(not(col.isNull)),expr(s"percentile_approx(band_1,0.95)")
    val builder = scriptBuilder.generateFunction()
    val expressionCols: Seq[Column] = bandColumns.flatMap(col => builder(df.col(col), col))
    val renamedCols = {
      if (maybeBandLabels.map(_.size).getOrElse(0) == expressionCols.size) {
        expressionCols.zip(maybeBandLabels.get).map(t => t._1.as(t._2))
      } else {
        expressionCols
      }
    }

    val filteredDF =
    if(scriptBuilder.nodataIsIgnored) {
      dataframe.filter(bandColumns.map(col => df.col(col).isNotNull and !df.col(col).isNaN).reduce(_ or _))
    }else{
      dataframe
    }

    val aggregated = filteredDF.groupBy("date", "feature_index").agg(renamedCols.head, renamedCols.tail: _*)
    if (scriptBuilder.nodataIsIgnored) {
      // why this complex? Because spark was spending a lot of time processing nodata rows, using only one partition
      // this approach filters out nodata for the computation, but restores it in the output.
      val requiredRows = dataframe.select("date", "feature_index").distinct()
      requiredRows.join(aggregated, Seq("date", "feature_index"), "left")
    } else {
      aggregated
    }
  }

  private def aggregateByDateAndPolygon(pixelRDD: RDD[Row], scriptBuilder: SparkAggregateScriptBuilder, bandCount: Int, cellType: CellType, outputOptions: AggregateOutputOptions, maybeBandLabels: Option[Seq[String]] = Option.empty[Seq[String]]) = {
    outputOptions.write(aggregateByDateAndPolygonDataFrame(pixelRDD, scriptBuilder, bandCount, cellType, maybeBandLabels))

    if (outputOptions.filesystem == AggregateOutputOptions.FILE) {
      CreoS3Utils.waitTillPathAvailable(Paths.get(outputOptions.path).resolve("_SUCCESS").toString)
    }
  }

  /*
  def computeMultibandCollectionTimeSeries(datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, startDate: ZonedDateTime, endDate: ZonedDateTime, statisticsCallback: StatisticsCallback[_ >: Seq[StatsMeanResult]], cancellationContext: CancellationContext, sc: SparkContext): Unit =
    computeMultibandCollectionTimeSeries(datacube, polygonsWithIndexMapping, crs, startDate, endDate, statisticsCallback, sc, denseMeansMultiBand, cancellationContext)
*/
  private def computeMultibandCollectionTimeSeries(datacube : MultibandTileLayerRDD[SpaceTimeKey], polygonsWithIndexMapping: PolygonsWithIndexMapping, crs: CRS, startDate: ZonedDateTime, endDate: ZonedDateTime, statisticsCallback: StatisticsCallback[_ >: Seq[MeanResult]], sc: SparkContext,
                                                      cancellationContext: CancellationContext): Unit = {
    import org.apache.spark.storage.StorageLevel._

    val (polygons, indexMapping) = polygonsWithIndexMapping

    // each polygon becomes a feature with a value that's equal to its position in the array
    val indexedFeatures = polygons
      .zipWithIndex
      .map { case (multiPolygon, index) => MultiPolygonFeature(multiPolygon, index.toDouble) }

    val byIndexMask = LayerProvider.createMaskLayer(indexedFeatures, crs, datacube.metadata, sc)

    try {
      val spatiallyPartitionedIndexMaskLayer: RDD[(SpatialKey, Tile)] with Metadata[LayoutDefinition] = ContextRDD(byIndexMask.persist(MEMORY_ONLY_2), byIndexMask.metadata)
      val combinedRDD = new OpenEOProcesses().leftJoinSpacetimeSpatial(datacube, spatiallyPartitionedIndexMaskLayer, leftOuterJoin = false)
      val zonalStats: RDD[(ZonedDateTime, Iterable[((ZonedDateTime, Int), Seq[RunningTotal])])] = combinedRDD.flatMap {
        case (date, (t1: MultibandTile, Some(t2: Tile))) =>
          ZonalRunningTotal(t1, t2)
            .map { case (featureIndex, totals) => ((date.time, featureIndex), totals) }
            .view.filterKeys { case (_, featureIndex) => featureIndex >= 0 }
        case (_, (_, None)) => Map.empty[(ZonedDateTime, Int), Seq[RunningTotal]]
      }
        .reduceByKey((a, b) => a.zip(b).map { case (total_a, total_b) => total_a + total_b })
        .groupBy { case ((date, _), _) => date }

      val statsByDate: collection.Map[ZonedDateTime, Map[Int, Seq[MeanResult]]] = zonalStats.mapValues(_.map{
        case ((date,id:Int),stats: Seq[RunningTotal]) => (id,stats.map{ meanResult: RunningTotal => new MeanResult(meanResult.validSum, meanResult.validCount, meanResult.totalCount,Option.empty,Option.empty)})
      }.toMap
      ).collectAsMap()


      for (stats <- statsByDate){
        val date = stats._1
        val valuesForDate: Map[Int, Seq[MeanResult]] = stats._2

        //the map might not contain results for all features, it is sparse, so we have to make it dense
        //we also have to merge results of features that were splitted because of overlap
        val denseResults = indexMapping.map { splitIndices =>
          val empty = MeanResult()

          splitIndices.flatMap(valuesForDate.get).fold(Seq.empty) { (denseMean1, denseMean2) =>
            val meansPairedByBand = denseMean1.zipAll(denseMean2, empty, empty)
            meansPairedByBand.map { case (leftMean, rightMean) => leftMean + rightMean }
          }
        }

        statisticsCallback.onComputed(date,denseResults)
      }
      statisticsCallback.onCompleted()
    }finally{
      byIndexMask.unpersist()
    }
  }

}
