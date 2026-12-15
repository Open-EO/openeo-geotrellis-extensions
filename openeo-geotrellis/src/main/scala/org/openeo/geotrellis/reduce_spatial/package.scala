package org.openeo.geotrellis

import geotrellis.layer.{SpaceTimeKey, SpatialKey}
import geotrellis.raster.{MultibandTile, isNoData}
import geotrellis.spark.MultibandTileLayerRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.sql.types.{DoubleType, IntegerType, StructField, StructType, TimestampType}
import org.openeo.geotrellis.aggregate_polygon.{AggregateOutputOptions, SparkAggregateScriptBuilder}
import org.openeo.geotrelliscommon.DatacubeSupport

package object reduce_spatial {
  private def spark: SparkSession = SparkSession.builder().getOrCreate()

  private def extractBandValues(multibandTile: MultibandTile, col: Int, row: Int, isFloatingPoint: Boolean): Seq[Any] =
    multibandTile.bands.map { tile =>
      if (isFloatingPoint) {
        val value = tile.getDouble(col, row)
        if (isNoData(value)) null else value
      } else {
        val value = tile.get(col, row)
        if (isNoData(value)) null else value
      }
    }

  private def aggregatePixels(pixelRdd: RDD[Row],
                              dateField: Option[StructField],
                              isFloatingPoint: Boolean,
                              bandCount: Int,
                              maybeBandLabels: Option[Seq[String]],
                              scriptBuilder: SparkAggregateScriptBuilder): DataFrame = {
    val dataType = if (isFloatingPoint) DoubleType else IntegerType
    val bandColumns = maybeBandLabels
      .getOrElse((0 until bandCount).map(bandIndex => s"band_$bandIndex"))

    val bandStructs = bandColumns.map(StructField(_, dataType))
    val df = spark.createDataFrame(pixelRdd, schema = StructType(dateField.toSeq ++ bandStructs))

    val filteredDf =
      if (scriptBuilder.nodataIsIgnored)
        df.filter(bandColumns
          .map { colName =>
            val col = df.col(colName)
            col.isNotNull and !col.isNaN
          }
          .reduce { _ or _ }
        )
      else df

    val expressionBuilder = scriptBuilder.generateFunction()
    val expressionColumns = for {
      colName <- bandColumns
      expressionColumn <- expressionBuilder(filteredDf.col(colName), colName)
    } yield expressionColumn

    dateField match {
      case Some(field) =>
        filteredDf
          .groupBy(field.name)
          .agg(expressionColumns.head, expressionColumns.tail: _*)
      case None =>
        filteredDf.agg(expressionColumns.head, expressionColumns.tail: _*)
    }
  }

  private def collectLocal(aggregated: DataFrame): DataFrame = {
    val session = aggregated.sparkSession
    session.createDataFrame(aggregated.collectAsList(), aggregated.schema)
  }

  private def reduceSpatiotemporalCubeDataFrame(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                                scriptBuilder: SparkAggregateScriptBuilder): DataFrame = {
    val isFloatingPoint = cube.metadata.cellType.isFloatingPoint
    val bandCount = new OpenEOProcesses().RDDBandCount(cube)

    val pixelRdd: RDD[Row] = for {
      keyedMultibandTile <- cube
      (spaceTimeKey, multibandTile) = keyedMultibandTile // odd that this doesn't work directly
      date = java.sql.Timestamp.from(spaceTimeKey.time.toInstant)
      row <- 0 until multibandTile.rows
      col <- 0 until multibandTile.cols
      bandValues = extractBandValues(multibandTile, col, row, isFloatingPoint)
    } yield Row.fromSeq(date +: bandValues)

    aggregatePixels(
      pixelRdd = pixelRdd,
      dateField = Some(StructField("date", TimestampType)),
      isFloatingPoint = isFloatingPoint,
      bandCount = bandCount,
      maybeBandLabels = DatacubeSupport.maybeBandLabels(cube),
      scriptBuilder = scriptBuilder
    )
  }

  private def reduceSpatialCubeDataFrame(cube: MultibandTileLayerRDD[SpatialKey],
                                         scriptBuilder: SparkAggregateScriptBuilder): DataFrame = {
    val isFloatingPoint = cube.metadata.cellType.isFloatingPoint
    val bandCount = new OpenEOProcesses().RDDBandCount(cube)

    val pixelRdd: RDD[Row] = for {
      multibandTile <- cube.values
      row <- 0 until multibandTile.rows
      col <- 0 until multibandTile.cols
      bandValues = extractBandValues(multibandTile, col, row, isFloatingPoint)
    } yield Row.fromSeq(bandValues)

    aggregatePixels(
      pixelRdd = pixelRdd,
      dateField = None,
      isFloatingPoint = isFloatingPoint,
      bandCount = bandCount,
      maybeBandLabels = DatacubeSupport.maybeBandLabels(cube),
      scriptBuilder = scriptBuilder
    )
  }

  def reduceSpatiotemporalCube(cube: MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder: SparkAggregateScriptBuilder,
                               outputDir: String): Unit =
    reduceSpatiotemporalCube(cube, scriptBuilder, AggregateOutputOptions(outputDir))

  def reduceSpatiotemporalCube(cube: MultibandTileLayerRDD[SpaceTimeKey], scriptBuilder: SparkAggregateScriptBuilder,
                               outputOptions: AggregateOutputOptions): Unit =
    outputOptions.write(reduceSpatiotemporalCubeDataFrame(cube, scriptBuilder))

  /**
   * In-memory variant: collects the reduced result on the driver as a local DataFrame
   * (date and band/statistic columns) without writing any output files.
   */
  def reduceSpatiotemporalCubeInMemory(cube: MultibandTileLayerRDD[SpaceTimeKey],
                                       scriptBuilder: SparkAggregateScriptBuilder): DataFrame =
    collectLocal(reduceSpatiotemporalCubeDataFrame(cube, scriptBuilder))

  def reduceSpatialCube(cube: MultibandTileLayerRDD[SpatialKey], scriptBuilder: SparkAggregateScriptBuilder,
                        outputDir: String): Unit =
    reduceSpatialCube(cube, scriptBuilder, AggregateOutputOptions(outputDir))

  def reduceSpatialCube(cube: MultibandTileLayerRDD[SpatialKey], scriptBuilder: SparkAggregateScriptBuilder,
                        outputOptions: AggregateOutputOptions): Unit =
    outputOptions.write(reduceSpatialCubeDataFrame(cube, scriptBuilder))

  /**
   * In-memory variant: collects the reduced result on the driver as a local DataFrame
   * (band/statistic columns) without writing any output files.
   */
  def reduceSpatialCubeInMemory(cube: MultibandTileLayerRDD[SpatialKey],
                                scriptBuilder: SparkAggregateScriptBuilder): DataFrame =
    collectLocal(reduceSpatialCubeDataFrame(cube, scriptBuilder))
}
