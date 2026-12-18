package org.openeo.geotrellis

import geotrellis.layer._
import geotrellis.proj4.CRS
import geotrellis.raster.histogram.Histogram
import geotrellis.raster.summary.Statistics
import geotrellis.spark._
import geotrellis.vector._
import org.apache.spark.SparkContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER
import org.openeo.geotrellis.aggregate_polygon.intern._
import org.openeo.geotrellis.aggregate_polygon.{AggregateOutputOptions, AggregatePolygonProcess, SparkAggregateScriptBuilder, intern}
import org.slf4j.{Logger, LoggerFactory}

import java.io.File
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util
import scala.jdk.CollectionConverters._


object ComputeStatsGeotrellisAdapter {
  private type JMap[K, V] = java.util.Map[K, V]
  private type JList[T] = java.util.List[T]

  private type MultibandMeans = Seq[MeanResult]

  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[ComputeStatsGeotrellisAdapter])

  // OpenEO doesn't return physical values
  private val noScaling = 1.0
  private val noOffset = 0.0

  private object Sigma0Band extends Enumeration {
    val VH, VV, Angle = Value
  }

  private def singleBand(bandIndex: Int): MultibandTileLayerRDD[SpaceTimeKey] => TileLayerRDD[SpaceTimeKey] =
    multiBandRdd => {
      val valueRdd = multiBandRdd.mapValues(multiBandTile => multiBandTile.band(bandIndex))
      ContextRDD(valueRdd, multiBandRdd.metadata)
    }


  private def toMap(histogram: Histogram[Double]): JMap[Double, Long] = {
    val buckets: JMap[Double, Long] = new util.HashMap[Double, Long]
    histogram.foreach { case (value, count) => buckets.put(value, count) }

    buckets
  }

  private def isoFormat(timestamp: ZonedDateTime): String = timestamp format DateTimeFormatter.ISO_DATE_TIME
}

class ComputeStatsGeotrellisAdapter(zookeepers: String, accumuloInstanceName: String) {
  import ComputeStatsGeotrellisAdapter._

  def this() = {
    this("","")
  }

  private val unusedCancellationContext = new CancellationContext(null, null)


  /**
   *
   * @deprecated Got replaced by more generic approaches, is not called from python
   */
  def compute_average_timeseries_from_datacube(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons, from_date: String, to_date: String, band_index: Int): JMap[String, JList[JList[Double]]] = {
    val computeStatsGeotrellis = new AggregatePolygonProcess()

    val startDate: ZonedDateTime = ZonedDateTime.parse(from_date)
    val endDate: ZonedDateTime = ZonedDateTime.parse(to_date)
    val statisticsCollector = new MultibandStatisticsCollector

    computeStatsGeotrellis.computeAverageTimeSeries(datacube.persist(MEMORY_AND_DISK_SER), polygons.polygons, polygons.crs, startDate, endDate, statisticsCollector, unusedCancellationContext, sc)

    statisticsCollector.results
  }


  /**
   * Writes means to an UTF-8 encoded JSON file.
   */
  def compute_generic_timeseries_from_datacube(reducer:String, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons, output_file: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer,new util.HashMap[String,Object]())
    this.compute_generic_timeseries_from_datacube(builder,datacube, polygons, output_file)
  }

  /**
   * Writes means to an UTF-8 encoded JSON file.
   */
  def compute_generic_timeseries_from_datacube(scriptBuilder:SparkAggregateScriptBuilder, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons, output_file: String): Unit =
    compute_generic_timeseries_from_datacube(scriptBuilder, datacube, polygons, AggregateOutputOptions(output_file))

  def compute_generic_timeseries_from_datacube(scriptBuilder: SparkAggregateScriptBuilder, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons, outputOptions: AggregateOutputOptions): Unit = {
    val computeStatsGeotrellis = new AggregatePolygonProcess()
    val bandCount = new OpenEOProcesses().RDDBandCount(datacube)

    if (polygons.polygons.isEmpty) {
      computeStatsGeotrellis.writeEmptyAggregateSpatial(scriptBuilder, datacube, bandCount, outputOptions)
      return
    }
    val splitPolygons = splitOverlappingPolygons(polygons.polygons.toIndexedSeq)

    if (splitPolygons._1.isEmpty) {
      computeStatsGeotrellis.writeEmptyAggregateSpatial(scriptBuilder, datacube, bandCount, outputOptions)
      return
    }

    computeStatsGeotrellis.aggregateSpatialGeneric(scriptBuilder, datacube.persist(MEMORY_AND_DISK_SER), splitPolygons, polygons.crs, bandCount, outputOptions)
  }

  /**
   * @param output_format     "csv" or "parquet"
   * @param output_filesystem "file" (local path) or "distributed" (path/URI on the Spark filesystem, e.g. s3a://...)
   */
  def compute_generic_timeseries_from_datacube(reducer: String, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons,
                                               output_path: String, output_format: String, output_filesystem: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object]())
    compute_generic_timeseries_from_datacube(builder, datacube, polygons, AggregateOutputOptions(output_path, output_format, output_filesystem))
  }

  /**
   * Variant for a reducer defined as process graph (as built by the Python driver's aggregate_spatial).
   */
  def compute_generic_timeseries_from_datacube(scriptBuilder: SparkAggregateScriptBuilder, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons,
                                               output_path: String, output_format: String, output_filesystem: String): Unit =
    compute_generic_timeseries_from_datacube(scriptBuilder, datacube, polygons, AggregateOutputOptions(output_path, output_format, output_filesystem))

  /**
   * In-memory variant for small results: returns a local DataFrame (date, feature_index, band columns),
   * to be converted on the Python side (toPandas), without writing any output files.
   */
  def compute_generic_timeseries_dataframe_from_datacube(reducer: String, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons): DataFrame = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object]())
    compute_generic_timeseries_dataframe_from_datacube(builder, datacube, polygons)
  }

  def compute_generic_timeseries_dataframe_from_datacube(scriptBuilder: SparkAggregateScriptBuilder, datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons): DataFrame = {
    val computeStatsGeotrellis = new AggregatePolygonProcess()
    val bandCount = new OpenEOProcesses().RDDBandCount(datacube)

    if (polygons.polygons.isEmpty) {
      return computeStatsGeotrellis.emptyAggregateSpatialDataFrame(scriptBuilder, datacube, bandCount)
    }
    val splitPolygons = splitOverlappingPolygons(polygons.polygons.toIndexedSeq)
    if (splitPolygons._1.isEmpty) {
      return computeStatsGeotrellis.emptyAggregateSpatialDataFrame(scriptBuilder, datacube, bandCount)
    }

    computeStatsGeotrellis.aggregateSpatialGenericInMemory(scriptBuilder, datacube.persist(MEMORY_AND_DISK_SER), splitPolygons, polygons.crs, bandCount)
  }

  def compute_generic_timeseries_from_datacube(reducer: String, datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                               geometry_wkts: JList[String], geometries_srs: String,
                                               output_dir: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_from_datacube(builder, datacube, geometry_wkts, geometries_srs, output_dir)
  }

  def compute_generic_timeseries_from_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                               datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                               geometry_wkts: JList[String], geometries_srs: String,
                                               output_dir: String): Unit = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometry(scriptBuilder, datacube, geometries, geometriesCrs,
      bandCount = new OpenEOProcesses().RDDBandCount(datacube), output_dir)
  }

  /**
   * @param output_format     "csv" or "parquet"
   * @param output_filesystem "file" (local path) or "distributed" (path/URI on the Spark filesystem, e.g. s3a://...)
   */
  def compute_generic_timeseries_from_datacube(reducer: String, datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                               geometry_wkts: JList[String], geometries_srs: String,
                                               output_path: String, output_format: String, output_filesystem: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_from_datacube(builder, datacube, geometry_wkts, geometries_srs,
      AggregateOutputOptions(output_path, output_format, output_filesystem))
  }

  /**
   * Variant for a reducer defined as process graph (as built by the Python driver's aggregate_spatial).
   */
  def compute_generic_timeseries_from_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                               datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                               geometry_wkts: JList[String], geometries_srs: String,
                                               output_path: String, output_format: String, output_filesystem: String): Unit =
    compute_generic_timeseries_from_datacube(scriptBuilder, datacube, geometry_wkts, geometries_srs,
      AggregateOutputOptions(output_path, output_format, output_filesystem))

  def compute_generic_timeseries_from_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                               datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                               geometry_wkts: JList[String], geometries_srs: String,
                                               outputOptions: AggregateOutputOptions): Unit = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometry(scriptBuilder, datacube, geometries, geometriesCrs,
      bandCount = new OpenEOProcesses().RDDBandCount(datacube), outputOptions)
  }

  /**
   * In-memory variant for small results: returns a local DataFrame (date, feature_index, band columns),
   * to be converted on the Python side (toPandas), without writing any output files.
   */
  def compute_generic_timeseries_dataframe_from_datacube(reducer: String, datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                                         geometry_wkts: JList[String], geometries_srs: String): DataFrame = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_dataframe_from_datacube(builder, datacube, geometry_wkts, geometries_srs)
  }

  def compute_generic_timeseries_dataframe_from_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                                         datacube: MultibandTileLayerRDD[SpaceTimeKey],
                                                         geometry_wkts: JList[String], geometries_srs: String): DataFrame = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometryInMemory(scriptBuilder, datacube, geometries, geometriesCrs,
      bandCount = new OpenEOProcesses().RDDBandCount(datacube))
  }

  def compute_generic_timeseries_from_spatial_datacube(reducer: String,
                                                       datacube: MultibandTileLayerRDD[SpatialKey],
                                                       geometry_wkts: JList[String], geometries_srs: String,
                                                       output_dir: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_from_spatial_datacube(builder, datacube, geometry_wkts, geometries_srs, output_dir)
  }

  def compute_generic_timeseries_from_spatial_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                                       datacube: MultibandTileLayerRDD[SpatialKey],
                                                       geometry_wkts: JList[String], geometries_srs: String,
                                                       output_dir: String): Unit = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometryWithSpatialCube(scriptBuilder, datacube, geometries,
      geometriesCrs, bandCount = new OpenEOProcesses().RDDBandCount(datacube), output_dir)
  }

  /**
   * @param output_format     "csv" or "parquet"
   * @param output_filesystem "file" (local path) or "distributed" (path/URI on the Spark filesystem, e.g. s3a://...)
   */
  def compute_generic_timeseries_from_spatial_datacube(reducer: String,
                                                       datacube: MultibandTileLayerRDD[SpatialKey],
                                                       geometry_wkts: JList[String], geometries_srs: String,
                                                       output_path: String, output_format: String, output_filesystem: String): Unit = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_from_spatial_datacube(builder, datacube, geometry_wkts, geometries_srs,
      AggregateOutputOptions(output_path, output_format, output_filesystem))
  }

  /**
   * Variant for a reducer defined as process graph (as built by the Python driver's aggregate_spatial).
   */
  def compute_generic_timeseries_from_spatial_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                                       datacube: MultibandTileLayerRDD[SpatialKey],
                                                       geometry_wkts: JList[String], geometries_srs: String,
                                                       output_path: String, output_format: String, output_filesystem: String): Unit =
    compute_generic_timeseries_from_spatial_datacube(scriptBuilder, datacube, geometry_wkts, geometries_srs,
      AggregateOutputOptions(output_path, output_format, output_filesystem))

  def compute_generic_timeseries_from_spatial_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                                       datacube: MultibandTileLayerRDD[SpatialKey],
                                                       geometry_wkts: JList[String], geometries_srs: String,
                                                       outputOptions: AggregateOutputOptions): Unit = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometryWithSpatialCube(scriptBuilder, datacube, geometries,
      geometriesCrs, bandCount = new OpenEOProcesses().RDDBandCount(datacube), outputOptions)
  }

  /**
   * In-memory variant for small results: returns a local DataFrame (feature_index, band columns),
   * to be converted on the Python side (toPandas), without writing any output files.
   */
  def compute_generic_timeseries_dataframe_from_spatial_datacube(reducer: String,
                                                                 datacube: MultibandTileLayerRDD[SpatialKey],
                                                                 geometry_wkts: JList[String], geometries_srs: String): DataFrame = {
    val builder = new SparkAggregateScriptBuilder
    builder.expressionEnd(reducer, new util.HashMap[String, Object])
    compute_generic_timeseries_dataframe_from_spatial_datacube(builder, datacube, geometry_wkts, geometries_srs)
  }

  def compute_generic_timeseries_dataframe_from_spatial_datacube(scriptBuilder: SparkAggregateScriptBuilder,
                                                                 datacube: MultibandTileLayerRDD[SpatialKey],
                                                                 geometry_wkts: JList[String], geometries_srs: String): DataFrame = {
    val geometries = geometry_wkts.asScala.map(_.parseWKT()).toSeq
    val geometriesCrs = CRS.fromName(geometries_srs)

    new AggregatePolygonProcess().aggregateSpatialForGeometryWithSpatialCubeInMemory(scriptBuilder, datacube, geometries,
      geometriesCrs, bandCount = new OpenEOProcesses().RDDBandCount(datacube))
  }

  /**
   * @deprecated histograms are not supported in openEO
   */
  def compute_histograms_time_series_from_datacube(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons,
                                                   from_date: String, to_date: String, band_index: Int
                                                  ): JMap[String, JList[JList[JMap[Double, Long]]]] = { // date -> polygon -> band -> value/count
    val histogramsCollector = new MultibandHistogramsCollector
    _compute_histograms_time_series_from_datacube(datacube, polygons, from_date, to_date, band_index, histogramsCollector)
    histogramsCollector.results
  }

  /**
   * @deprecated
   */
  def compute_median_time_series_from_datacube(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons,
                                               from_date: String, to_date: String, band_index: Int
                                              ): JMap[String, JList[JList[Double]]] = {
    val mediansCollector = new MultibandMediansCollector
    _compute_histograms_time_series_from_datacube(datacube, polygons, from_date, to_date, band_index, mediansCollector)
    mediansCollector.results
  }

  /**
   * @deprecated
   */
  def compute_sd_time_series_from_datacube(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons,
                                           from_date: String, to_date: String, band_index: Int
                                          ): JMap[String, JList[JList[Double]]] = { // date -> polygon -> value/count
    val stdDevCollector = new MultibandStdDevCollector
    _compute_histograms_time_series_from_datacube(datacube, polygons, from_date, to_date, band_index, stdDevCollector)
    stdDevCollector.results
  }

  private def _compute_histograms_time_series_from_datacube(datacube: MultibandTileLayerRDD[SpaceTimeKey], polygons: ProjectedPolygons, from_date: String, to_date: String, band_index: Int, histogramsCollector: StatisticsCallback[_ >: Seq[Histogram[Double]]]): Unit = {
    val startDate: ZonedDateTime = ZonedDateTime.parse(from_date)
    val endDate: ZonedDateTime = ZonedDateTime.parse(to_date)
    intern.computeHistogramTimeSeries(datacube, polygons.polygons, polygons.crs, startDate, endDate, histogramsCollector, unusedCancellationContext, sc)
  }

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatiotemporal_cube(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                         scriptBuilder: SparkAggregateScriptBuilder, outputDir: String): Unit =
    reduce_spatial.reduceSpatiotemporalCube(cube, scriptBuilder, outputDir)

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatiotemporal_cube(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                         scriptBuilder: SparkAggregateScriptBuilder,
                                         output_path: String, output_format: String, output_filesystem: String): Unit =
    reduce_spatial.reduceSpatiotemporalCube(cube, scriptBuilder,
      AggregateOutputOptions(output_path, output_format, output_filesystem))

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatiotemporal_cube(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                         scriptBuilder: SparkAggregateScriptBuilder,
                                         outputOptions: AggregateOutputOptions): Unit =
    reduce_spatial.reduceSpatiotemporalCube(cube, scriptBuilder, outputOptions)

  /**
   * In-memory variant: returns a local DataFrame (date and band/statistic columns),
   * to be converted on the Python side (toPandas), without writing any output files.
   */
  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatiotemporal_cube_dataframe(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                                   scriptBuilder: SparkAggregateScriptBuilder): DataFrame =
    reduce_spatial.reduceSpatiotemporalCubeInMemory(cube, scriptBuilder)

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatial_cube(cube: MultibandTileLayerRDD[SpatialKey], scriptBuilder: SparkAggregateScriptBuilder,
                                  outputDir: String): Unit =
    reduce_spatial.reduceSpatialCube(cube, scriptBuilder, outputDir)

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatial_cube(cube: MultibandTileLayerRDD[SpatialKey], scriptBuilder: SparkAggregateScriptBuilder,
                                  output_path: String, output_format: String, output_filesystem: String): Unit =
    reduce_spatial.reduceSpatialCube(cube, scriptBuilder,
      AggregateOutputOptions(output_path, output_format, output_filesystem))

  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatial_cube(cube: MultibandTileLayerRDD[SpatialKey], scriptBuilder: SparkAggregateScriptBuilder,
                                  outputOptions: AggregateOutputOptions): Unit =
    reduce_spatial.reduceSpatialCube(cube, scriptBuilder, outputOptions)

  /**
   * In-memory variant: returns a local DataFrame (band/statistic columns),
   * to be converted on the Python side (toPandas), without writing any output files.
   */
  //noinspection ScalaUnusedSymbol
  def reduce_spatial_spatial_cube_dataframe(cube: MultibandTileLayerRDD[SpatialKey],
                                            scriptBuilder: SparkAggregateScriptBuilder): DataFrame =
    reduce_spatial.reduceSpatialCubeInMemory(cube, scriptBuilder)

  private def sc: SparkContext = SparkContext.getOrCreate()


  private class StatisticsCollector extends StatisticsCallback[MeanResult] {
    import java.util._

    val results: JMap[String, JList[Double]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[Double]])

    override def onComputed(date: ZonedDateTime, results: Seq[MeanResult]): Unit = {
      val means = results.map(_.mean)

      this.results.put(isoFormat(date), means.asJava)
    }

    override def onCompleted(): Unit = ()
  }

  private class MultibandStatisticsCollector extends StatisticsCallback[Seq[MeanResult]] {
    import java.util._

    val results: JMap[String, JList[JList[Double]]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[JList[Double]]])

    override def onComputed(date: ZonedDateTime, results: Seq[Seq[MeanResult]]): Unit = {
      val means = results.map(_.map(_.mean))

      this.results.put(isoFormat(date), means.map(_.asJava).asJava)
    }

    override def onCompleted(): Unit = ()
  }

  private class MultibandStatisticsWriter(outputFile: File) extends StatisticsCallback[MultibandMeans] with AutoCloseable {
    import com.fasterxml.jackson.core.JsonEncoding.UTF8
    import com.fasterxml.jackson.databind.ObjectMapper

    private val jsonGenerator = (new ObjectMapper).getFactory.createGenerator(outputFile, UTF8)

    jsonGenerator.synchronized {
      jsonGenerator.writeStartObject()
      jsonGenerator.flush()
    }

    override def onComputed(date: ZonedDateTime, polygonalMultibandMeans: Seq[MultibandMeans]): Unit =
      jsonGenerator.synchronized {
        jsonGenerator.writeArrayFieldStart(isoFormat(date))

        for (polygon <- polygonalMultibandMeans) {
          jsonGenerator.writeStartArray()

          for (bandMean <- polygon)
            if (bandMean.mean.isNaN) jsonGenerator.writeNull()
            else jsonGenerator.writeNumber(bandMean.mean)

          jsonGenerator.writeEndArray()
        }

        jsonGenerator.writeEndArray()
        jsonGenerator.flush()
      }

    override def onCompleted(): Unit =
      jsonGenerator.synchronized {
        jsonGenerator.writeEndObject()
        jsonGenerator.flush()
      }

    override def close(): Unit = jsonGenerator.close()
  }

  private class HistogramsCollector extends StatisticsCallback[Histogram[Double]] {
    import java.util._

    val results: JMap[String, JList[JMap[Double, Long]]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[JMap[Double, Long]]])

    override def onComputed(date: ZonedDateTime, results: Seq[Histogram[Double]]): Unit = {
      val polygonalHistograms = results map toMap

      this.results.put(isoFormat(date), polygonalHistograms.asJava)
    }

    override def onCompleted(): Unit = ()
  }

  private class MultibandHistogramsCollector extends StatisticsCallback[Seq[Histogram[Double]]] {
    import java.util._

    val results: JMap[String, JList[JList[JMap[Double, Long]]]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[JList[JMap[Double, Long]]]])

    override def onComputed(date: ZonedDateTime, results: Seq[Seq[Histogram[Double]]]): Unit = {
      val polygonalHistograms: Seq[JList[JMap[Double, Long]]] = results.map( _.map(toMap).asJava)
      this.results.put(isoFormat(date), polygonalHistograms.asJava)
    }

    override def onCompleted(): Unit = ()
  }

  private class MultibandMediansCollector extends StatisticsCallback[intern.MultibandHistogram[Double]] {
    import java.util._

    val results: JMap[String, JList[JList[Double]]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[JList[Double]]])

    override def onComputed(date: ZonedDateTime, multibandHistograms: Seq[MultibandHistogram[Double]]): Unit = {
      val polygonalMultibandMedians: Seq[JList[Double]] = for {
        multibandHistogram <- multibandHistograms
        multibandMedian = multibandHistogram.map(_.median().getOrElse(Double.NaN))
      } yield multibandMedian.asJava

      this.results.put(isoFormat(date), polygonalMultibandMedians.asJava)
    }

    override def onCompleted(): Unit = ()
  }

  private class MultibandStdDevCollector extends StatisticsCallback[Seq[Histogram[Double]]] {
    import java.util._

    val results: JMap[String, JList[JList[Double]]] =
      Collections.synchronizedMap(new util.HashMap[String, JList[JList[Double]]])

    override def onComputed(date: ZonedDateTime, results: Seq[Seq[Histogram[Double]]]): Unit = {
      val polygonalStdDevs: Seq[JList[Double]] = results.map( _.map(_.statistics().getOrElse(Statistics.EMPTYDouble()).stddev).asJava)
      this.results.put(isoFormat(date), polygonalStdDevs.asJava)
    }

    override def onCompleted(): Unit = ()
  }
}
