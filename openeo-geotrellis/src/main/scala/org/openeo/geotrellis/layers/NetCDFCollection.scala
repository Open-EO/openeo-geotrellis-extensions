package org.openeo.geotrellis.layers

import geotrellis.layer.{FloatingLayoutScheme, KeyBounds, LayoutDefinition, LayoutScheme, Metadata, SpaceTimeKey, SpatialKey, TemporalKey, TemporalProjectedExtent, TileLayerMetadata}
import geotrellis.proj4.LatLng
import geotrellis.raster.{CellSize, CellType, ConvertTargetCellType, MultibandTile, RasterExtent}
import geotrellis.spark.{ContextRDD, MultibandTileLayerRDD, withTilerMethods, _}
import geotrellis.spark.tiling.Tiler
import geotrellis.spark.partition.SpacePartitioner
import geotrellis.vector._
import org.apache.spark.{Partitioner, SparkContext}
import org.apache.spark.rdd.RDD
import org.openeo.geotrellis.ProjectedPolygons
import org.openeo.geotrellis.GeneralUtils.cellTypeUnionWithNoData
import org.openeo.geotrelliscommon.{ByTileSpacetimePartitioner, DataCubeParameters, DatacubeSupport}
import org.openeo.opensearch.{OpenSearchClient, OpenSearchResponses}
import org.slf4j.{Logger, LoggerFactory}
import ucar.nc2.dataset.NetcdfDatasets

import java.time.format.DateTimeFormatter.ISO_OFFSET_DATE_TIME
import java.time.{LocalDate, ZoneId, ZonedDateTime}
import java.util
import scala.jdk.CollectionConverters._
import org.openeo.geotrellis.layers.raster_source.NetCDFRasterSource

object NetCDFCollection {

  private implicit val logger: Logger = LoggerFactory.getLogger("NetCDFCollection")

  private def toNetCDFSource(link: OpenSearchResponses.Link, bandName: String): String = {
    val href = link.href
    val hrefString = href.toString
    if (hrefString.startsWith("NETCDF:")) {
      s"$hrefString:$bandName"
    } else if ("file" == href.getScheme) {
      val localPath = java.nio.file.Paths.get(href).toString
      s"""NETCDF:"$localPath":$bandName"""
    } else {
      s"""NETCDF:"$hrefString":$bandName"""
    }
  }

  private def referenceRasterSource(stacItems: Seq[OpenSearchResponses.Feature]): NetCDFRasterSource = {
    val firstBandSource = stacItems
      .view
      .flatMap(_.links.view)
      .flatMap(link => link.bandNames.toSeq.flatten.view.map(bandName => toNetCDFSource(link, bandName)))
      .headOption
      .getOrElse(throw new IllegalArgumentException("No NetCDF assets with band names found in collection."))

    NetCDFRasterSource.fromSource(firstBandSource)
  }

  def datacube_seq(polygons: ProjectedPolygons, from_date: String, to_date: String,
                   metadata_properties: util.Map[String, Any], correlationId: String, dataCubeParameters: DataCubeParameters, osClient: OpenSearchClient): Seq[(Int, MultibandTileLayerRDD[SpaceTimeKey])] = {
    val sc = SparkContext.getOrCreate()
    val cube: RDD[(SpaceTimeKey, MultibandTile)] with Metadata[TileLayerMetadata[SpaceTimeKey]] = loadCollection(osClient, sc)
    Seq((0, cube))
  }

  //noinspection ScalaUnusedSymbol
  def empty_datacube_seq(polygons: ProjectedPolygons, from_date: String, to_date: String,
                         dataCubeParameters: DataCubeParameters, cellType: CellType, cellSize: CellSize) : Seq[(Int, MultibandTileLayerRDD[SpaceTimeKey])] = {
    Seq(
      emptyCollection(ProjectedExtent(polygons.polygons.toSeq.extent, polygons.crs), from_date, to_date, zoom = 0,
        FloatingLayoutScheme(dataCubeParameters.tileSize), cellType, cellSize
      )
    )
  }

  private case class BandSlice(name: String, source: NetCDFRasterSource, index: Int, projected: ProjectedExtent) {
    def read(): geotrellis.raster.Tile = try {
      source.read(Seq(index)).get.tile.band(0)
    } catch {
      case e: Exception =>
        throw new IllegalArgumentException(s"load_stac/load_collection: Error while reading ${source.path} with band $name. Error message: ${e.getMessage}", e)
    }
  }

  def loadCollection(osClient: OpenSearchClient, sc: SparkContext): MultibandTileLayerRDD[SpaceTimeKey] = {
    val stacItems = osClient.getProducts("", None, null, Map[String, Any](), "", "")
    val referenceGridExtent = referenceRasterSource(stacItems).gridExtent

    sc.setJobDescription(s"load_stac from netCDFs - ${stacItems.head.id} - ${stacItems.head.links.head.href}")
    val resolutions = stacItems.flatMap(_.resolution).distinct
    if (resolutions.length > 1) {
      logger.warn(s"Multiple resolutions found in netCDF collection: ${resolutions.mkString("(", ", ", ")")}. We expect all assets to have the same resolution.")
    }

    val crs = stacItems.flatMap(_.crs).distinct
    if (crs.length > 1) {
      throw new IllegalArgumentException("All items in a collection must have the same CRS")
    }

    // Plan from coordinate variables and headers only. Keep the existing one-item-per-task
    // parallelism without shuffling the catalogue or materialising raster data for metadata.
    val plans = sc.parallelize(stacItems, stacItems.length).flatMap(f => {
      val slices = f.links.flatMap(l => {
        val targetCellType = l.datatype.map(t => ConvertTargetCellType(t.withNoData(l.nodata)))
        l.bandNames.get.flatMap(b => {
          val source = toNetCDFSource(l, b)
          try {
            val rs = NetCDFRasterSource.fromSource(source, targetCellType = targetCellType)
            val timeValues = {
              val ds = NetcdfDatasets.openDataset(rs.path, true, null)
              try {
                val variable = Option(ds.findVariable(rs.variableName)).getOrElse(
                  throw new IllegalArgumentException(s"Variable '${rs.variableName}' not found in ${rs.path}.")
                )
                val conventions: String = Option(ds.findGlobalAttributeIgnoreCase("Conventions"))
                  .map(_.getStringValue)
                  .getOrElse("")
                val dimensions = variable.getDimensions.asScala.map(_.getShortName).toList
                val extraDim = dimensions.filterNot(d => d == "x" || d == "y")
                val tVar = Option(ds.findVariable("t"))
                  .getOrElse(throw new IllegalArgumentException(s"Time dimension variable 't' not found in ${rs.path}."))
                val units = Option(tVar.attributes().findAttributeIgnoreCase("units")).map(_.getStringValue).orNull

                if (!conventions.startsWith("CF-1")) {
                  throw new IllegalArgumentException(s"Only netCDF files with CF-1.x conventions are supported by this openEO backend, but found ${conventions}.")
                }
                if (extraDim != List("t")) {
                  throw new IllegalArgumentException("Only netCDF files with a time dimension named 't' are supported by this openEO backend.")
                }
                if (units != "days since 1990-01-01") {
                  throw new IllegalArgumentException("Only netCDF files with a time dimension in 'days since 1990-01-01' are supported by this openEO backend.")
                }

                val bandCount: Int = if (variable.getRank == 3) variable.getDimension(0).getLength else 1
                val timeArray = tVar.read()
                (0 until bandCount).map(i => timeArray.getDouble(i).toInt)
              } finally {
                ds.close()
              }
            }

            val projected = ProjectedExtent(rs.extent, rs.crs)
            val origin = LocalDate.of(1990, 1, 1).atStartOfDay(ZoneId.of("UTC"))
            timeValues.zipWithIndex.map { case (day, index) =>
              (origin.plusDays(day), BandSlice(b, rs, index, projected))
            }
          } catch {
            case e: Exception => {
              throw new IllegalArgumentException(s"load_stac/load_collection: Error while reading ${source} with band $b. Error message: ${e.getMessage}", e)
            }
          }

        })
      })
      slices.groupMap(_._1)(_._2).iterator.map { case (timestamp, entries) =>
        (TemporalProjectedExtent(entries.head.projected, timestamp), entries.sortBy(_.name))
      }
    })

    // One item per partition, typically with the same footprint for all dates.
    val footprints = plans.mapPartitions { slices =>
      slices.map { case (key, bands) => (key.extent, bands.head.source.cellType) }.distinct
    }.collect().distinct
    val cellType = footprints.map(_._2).reduce(cellTypeUnionWithNoData)
    val sourceExtent = footprints.map(_._1).reduce(_ combine _)
    val snappedExtent = referenceGridExtent.createAlignedGridExtent(sourceExtent).extent
    val layout = LayoutDefinition(RasterExtent(snappedExtent, referenceGridExtent.cellSize), 128)

    val spatialBounds = KeyBounds(layout.mapTransform(snappedExtent))
    val temporalBounds = KeyBounds(SpaceTimeKey(spatialBounds.minKey, TemporalKey(LocalDate.of(1990, 1, 1).atStartOfDay(ZoneId.of("UTC")))), SpaceTimeKey(spatialBounds.maxKey, TemporalKey(LocalDate.now().atStartOfDay(ZoneId.of("UTC")))))

    val keys: Array[SpatialKey] = sc.parallelize(footprints.map(_._1).distinct.toSeq)
      .map(_.toPolygon())
      .clipToGrid(layout)
      .map(_._1)
      .distinct()
      .collect()
    val partitioner: Partitioner = new SpacePartitioner(temporalBounds)(implicitly, implicitly, new ByTileSpacetimePartitioner(Some(keys)))

    val metadata = TileLayerMetadata[SpaceTimeKey](cellType, layout, snappedExtent, crs(0), temporalBounds)
    // Each iterator step now holds just one timestamp, even for long time series.
    val features = plans.mapValues(bands => MultibandTile(bands.map(_.read())))
    val retiled: RDD[(SpaceTimeKey, MultibandTile)] = features.tileToLayout(metadata, Tiler.Options(partitioner = partitioner))
    logger.info(s"Created cube for netCDF samples with metadata ${metadata} and partitioner ${partitioner.asInstanceOf[SpacePartitioner[SpaceTimeKey]].index}")
    val cRDD = ContextRDD(retiled, metadata)
    cRDD.name = s"load_stac netCDFCollection ${stacItems.head.id} "
    cRDD
  }

  private def emptyCollection(projectedExtent: ProjectedExtent, from_date: String, to_date: String, zoom: Int,
                              layoutScheme: LayoutScheme, cellType: CellType, cellSize: CellSize): (Int, MultibandTileLayerRDD[SpaceTimeKey]) = {
    val sc = SparkContext.getOrCreate()

    val metadata = DatacubeSupport.layerMetadata(
      projectedExtent,
      ZonedDateTime.parse(from_date, ISO_OFFSET_DATE_TIME),
      ZonedDateTime.parse(to_date, ISO_OFFSET_DATE_TIME),
      zoom,
      cellType,
      layoutScheme,
      cellSize,
      globalBounds = None,
    )

    zoom -> MultibandTileLayerRDD(sc.emptyRDD, metadata)
  }

}
