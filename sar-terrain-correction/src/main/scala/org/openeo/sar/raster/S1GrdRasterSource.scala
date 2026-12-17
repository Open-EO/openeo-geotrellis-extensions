package org.openeo.sar.raster

import com.github.benmanes.caffeine.cache.Caffeine
import geotrellis.proj4.CRS
import geotrellis.raster.io.geotiff.OverviewStrategy
import geotrellis.raster.resample.ResampleMethod
import geotrellis.raster.{CellSize, CellType, FloatArrayTile, FloatConstantNoDataCellType, GridBounds, GridExtent, MultibandTile, Raster, RasterMetadata, RasterSource, ResampleTarget, StringName, TargetCellType}
import geotrellis.vector.Extent
import org.openeo.sar.{SarBands, SceneContext, SceneSpec, TerrainCorrectionProcessor}
import org.slf4j.LoggerFactory

import java.util.concurrent.TimeUnit

/** A [[RasterSource]] whose pixels are produced by SAR terrain correction
 *  (calibration + range-Doppler orthorectification).
 *
 *  Bands follow the fixed layout of [[SarBands]] (VV, VH, HH, HV, mask, ...), whatever the polarisations of the
 *  scene or the processing config: bands the backend does not compute for this scene read as NaN.
 *
 *  All expensive state (orbit, LUTs, open RasterSources) lives in the
 *  [[SceneContext]] which is built once and shared across all reads.
 *  The [[TerrainCorrectionProcessor]] is injected so that the caller can
 *  choose backend (native / ONNX), DEM and geoid sources. */
final class S1GrdRasterSource(
  val sceneSpec: SceneSpec,
  val processor: TerrainCorrectionProcessor,
  override val gridExtent: GridExtent[Long],
  override val crs: CRS,
  override val name: StringName,
  override val targetCellType: Option[TargetCellType] = None
) extends RasterSource {

  @transient private lazy val logger = LoggerFactory.getLogger(getClass)

  // Opened on first read, in the JVM that reads (the executor); never serialized.
  @transient private lazy val sceneContext: SceneContext = S1GrdRasterSource.scene(processor, sceneSpec)

  override def metadata: RasterMetadata = this

  override def bandCount: Int = SarBands.count

  override def cellType: CellType =
    targetCellType.map(_.cellType).getOrElse(FloatConstantNoDataCellType)

  override def resolutions: List[CellSize] = List(gridExtent.cellSize)

  override def attributes: Map[String, String] = Map.empty

  override def attributesForBand(band: Int): Map[String, String] = Map.empty

  // ---- reprojection / resample -----------------------------------------------

  override protected def reprojection(targetCRS: CRS,
                                      resampleTarget: ResampleTarget,
                                      method: ResampleMethod,
                                      strategy: OverviewStrategy): RasterSource = {
    val newGridExtent = resampleTarget(gridExtent.reproject(crs, targetCRS))
    new S1GrdRasterSource(
      sceneSpec.copy(crs = targetCRS, cellSize = newGridExtent.cellSize),
      processor, newGridExtent, targetCRS, name, targetCellType)
  }

  override def resample(resampleTarget: ResampleTarget,
                        method: ResampleMethod,
                        strategy: OverviewStrategy): RasterSource = {
    val newGridExtent = resampleTarget(gridExtent)
    new S1GrdRasterSource(
      sceneSpec.copy(cellSize = newGridExtent.cellSize),
      processor, newGridExtent, crs, name, targetCellType)
  }

  /**
   * Fake override of convert: STAC metadata sets GRD to uint16, but the sar_backscatter process always results in float.
   *
   */
  override def convert(targetCellType: TargetCellType): RasterSource =
    this

  // ---- reads -----------------------------------------------------------------

  /** Efficient multi-extent read: shares per-pixel geometry work via the
   *  shared [[SceneContext]] (no repeated XML parsing or RasterSource opens). */
  override def readExtents(extents: Iterable[Extent],
                           bands: Seq[Int]): Iterator[Raster[MultibandTile]] = {
    val requested = if (bands.isEmpty) 0 until bandCount else bands
    val backendBands = requested.map(SarBands.backendIndex(_, sceneSpec.polarisations, sceneSpec.config))
    val computed = backendBands.flatten.distinct
    if (computed.isEmpty) return extents.iterator.map { extent =>
      val cols = math.round(extent.width / cellSize.width).toInt
      val rows = math.round(extent.height / cellSize.height).toInt
      Raster(MultibandTile(requested.map(_ => FloatArrayTile.empty(cols, rows))), extent)
    }

    val position = computed.zipWithIndex.toMap
    processor.readExtents(sceneContext, extents, computed).map { raster =>
      val tiles = backendBands.map {
        case Some(band) => raster.tile.band(position(band))
        case None => FloatArrayTile.empty(raster.tile.cols, raster.tile.rows)
      }
      Raster(MultibandTile(tiles), raster.extent)
    }
  }

  override def read(extent: Extent, bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    extent.intersection(gridExtent.extent) match {
      case None =>
        logger.debug(s"sar_backscatter: requested extent $extent does not intersect extent ${gridExtent.extent} of item ${sceneSpec.stacItemUrl}")
        None
      case Some(clipped) =>
        readExtents(List(clipped), bands).nextOption()
    }
  }

  override def read(bounds: GridBounds[Long], bands: Seq[Int]): Option[Raster[MultibandTile]] = {
    val extent = gridExtent.extentFor(bounds, clamp = true)
    read(extent, bands)
  }
}

object S1GrdRasterSource {
  private val logger = LoggerFactory.getLogger(getClass)

  // String keys: Scala case objects are not guaranteed to stay singletons after Kryo deserialization.
  private final case class Key(processorId: String, stacItemUrl: String, pols: Seq[String], config: String,
                               demSearchExtent: Option[Extent])

  // Executor data is grouped by product (= scene), so a handful of entries suffices; the cache only bridges
  // separately deserialized copies of a source within a task.
  private val scenes = Caffeine.newBuilder()
    .maximumSize(4)
    .expireAfterAccess(10, TimeUnit.MINUTES)
    .build[Key, SceneContext]()

  private[sar] def scene(processor: TerrainCorrectionProcessor, spec: SceneSpec): SceneContext = {
    val key = Key(processor.instanceId, spec.stacItemUrl.toString, spec.polarisations.map(_.code),
      spec.config.toString, spec.demSearchExtentWgs84)
    val opened = scenes.get(key, (_: Key) => {
      logger.info(s"sar_backscatter: Opening ${spec.stacItemUrl}, pols=${spec.polarisations.map(_.code).mkString(",")}, " +
        s"crs=${spec.crs}, cellSize=${spec.cellSize}, coefficient=${spec.config.normalization}")
      processor.openScene(spec.stacItemUrl, spec.cellSize, spec.crs, spec.polarisations, spec.config, spec.demSearchExtentWgs84,
        spec.assets)
    })
    // cellSize/crs are not part of the key: they do not affect what openScene parses.
    opened.copy(cellSize = spec.cellSize, crs = spec.crs)
  }
}
