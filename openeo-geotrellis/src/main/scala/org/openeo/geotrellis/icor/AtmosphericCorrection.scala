package org.openeo.geotrellis.icor

import java.util
import java.util.Locale
import geotrellis.layer._
import geotrellis.raster.resample.Average
import geotrellis.raster.{ConstantTile, FloatConstantNoDataCellType, FloatConstantTile, MultibandTile, NODATA, Tile, isData, isNoData}
import geotrellis.spark._
import org.apache.spark.api.java.JavaSparkContext
import org.openeo.geotrellis.EmptyMultibandTile
import org.openeo.geotrellis.GeneralUtils.safeConvert
import org.openeo.geotrellis.smac.SMACCorrection
import org.openeo.geotrellis.water_vapor.{CWVProvider, ConstantCWVProvider}
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._

class AtmosphericCorrection extends Serializable {
  import AtmosphericCorrection.SpectralBand

  val logger = LoggerFactory.getLogger(classOf[AtmosphericCorrection])

    def correct(
                 method:String,
                 jsc: JavaSparkContext,
                 datacube: MultibandTileLayerRDD[SpaceTimeKey],
                 bandIds:java.util.List[String],
                 overrideParams:java.util.List[Double], // sza,vza,raa,gnd,aot,cwv,ozone <- if other than NaN, it will use the value as constant tile
                 elevationSource: String,
                 sensorId: String, // SENTINEL2 and LANDSAT8 for now
                 // TODO: in the future SENTINEL2A,SENTINEL2B,... granulation will be needed
                 appendDebugBands: Boolean // this will add sza,vza,raa,gnd,aot,cwv to the multiband tile result (multiplied by 100 for meaningful approximate values in uint16)
               ): ContextRDD[SpaceTimeKey, MultibandTile, TileLayerMetadata[SpaceTimeKey]]  = {
    val sc = JavaSparkContext.toSparkContext(jsc)

    // no more changes in sensordescriptor beyond broadcast, because it won't be synched to the workers
    val sensorDescriptorBC=sc.broadcast(
      if(method.toUpperCase().equals("SMAC")){
        logger.info("Using SMAC")
        new SMACCorrection()
      }else{
        logger.info("Using ICOR")
        sensorId.toUpperCase() match {
          case "SENTINEL2"  => new Sentinel2Descriptor()
          case "LANDSAT8"   => new Landsat8Descriptor()
        }
      }
    )

    val crs = datacube.metadata.crs
    val layoutDefinition = datacube.metadata.layout

    val sentinel2 = sensorId.equalsIgnoreCase("SENTINEL2")
    val sentinel2Angles = Option.when(sentinel2)(new AtmosphericCorrection.Sentinel2Angles(
      bandIds.asScala.toVector, overrideParams.get(0), overrideParams.get(1), overrideParams.get(2)
    ))

    val auxDataAccum = sc.longAccumulator("Icor aux data loading")
    val correctionAccum = sc.longAccumulator("Icor correction")

    val cwvProvider = if(method.toUpperCase().equals("SMAC")){
      new ConstantCWVProvider(0.3)
    }else{
      sensorId.toUpperCase() match {
        case "SENTINEL2"  => new CWVProvider()
        case "LANDSAT8"   => new ConstantCWVProvider(0.3)
      }
    }
    
    new ContextRDD(
      datacube.mapPartitions(partition => {

        val aotProvider = new AOTProvider()

        val createElevationProvider: () => ElevationProvider = elevationSource.toUpperCase() match {
          case "DEM"  => () => new DEMProvider(layoutDefinition, crs)
          case "SRTM" => () => new SRTMProvider()
        }
        lazy val elevationProvider = createElevationProvider()

        partition.map {
          case (key, tile) if sentinel2Angles.exists(_.hasNoReflectance(tile)) =>
            // Nothing to correct, but preserve source bands and the optional debug band layout.
            val result = if (!appendDebugBands) tile else tile match {
              case _: EmptyMultibandTile => new EmptyMultibandTile(tile.cols, tile.rows, tile.cellType, tile.bandCount + 6)
              case _ => MultibandTile(tile.bands ++ Vector.fill(6)(EmptyMultibandTile.empty(tile.cellType, tile.cols, tile.rows)))
            }
            (key, result)
          case multibandtile =>
            (
              multibandtile._1,
              //          multibandtile._2.mapBands((b, tile) => tile.map(i => 23 ))
              {

                val (szaTile, vzaTile, saaTile, vaaTile) = sentinel2Angles match {
                  case Some(angles) => angles.select(multibandtile._1, multibandtile._2)
                  case None =>
                    def angleTile(overrideValue: Double, names: List[String]): Tile = {
                      if (!overrideValue.isNaN)
                        FloatConstantTile(overrideValue.toFloat, multibandtile._2.cols, multibandtile._2.rows)
                      else {
                        val index = findCaseInsensitive(bandIds, names)
                        if (index < 0) throw new IllegalArgumentException("Missing angle data.")
                        safeConvert(multibandtile._2.band(index), FloatConstantNoDataCellType)
                      }
                    }
                    val raa = overrideParams.get(2)
                    (
                      angleTile(overrideParams.get(0), List("sza", "sunZenithAngles")),
                      angleTile(overrideParams.get(1), List("vza", "viewZenithMean")),
                      angleTile(raa, List("saa", "sunAzimuthAngles")),
                      angleTile(if (raa.isNaN) Double.NaN else 0.0, List("vaa", "viewAzimuthMean"))
                    )
                }
                
                val raaTileDiff = saaTile - vaaTile
                val raaTile=raaTileDiff.mapDouble(v =>
                  ( if (v < -180.0) v+360.0 else if ( v > 180.0) v-360.0 else v ).abs  
                )

                val startMillis = System.currentTimeMillis();

                val demTile = if (overrideParams.get(3).isNaN) elevationProvider.compute(multibandtile._1, crs, layoutDefinition)
                              else FloatConstantTile(overrideParams.get(3).toFloat, multibandtile._2.cols, multibandtile._2.rows)
                val aotTile = if (overrideParams.get(4).isNaN) aotProvider.computeAOT(multibandtile._1, crs, layoutDefinition) 
                              else FloatConstantTile(overrideParams.get(4).toFloat, multibandtile._2.cols, multibandtile._2.rows)


                val afterAuxData = System.currentTimeMillis()
                auxDataAccum.add(afterAuxData-startMillis)

                val (cwvTile: Tile, result: MultibandTile) = correctTile(multibandtile, bandIds, szaTile, vzaTile, raaTile,aotTile, demTile, overrideParams, sensorDescriptorBC.value, cwvProvider, sentinel2)
                correctionAccum.add(System.currentTimeMillis() - afterAuxData)

                if (appendDebugBands)
                  MultibandTile(result.bands ++ Vector(
                    safeConvert(szaTile*100,multibandtile._2.cellType).toArrayTile(),
                    safeConvert(vzaTile*100,multibandtile._2.cellType).toArrayTile(),
                    safeConvert(raaTile*100,multibandtile._2.cellType).toArrayTile(),
                    safeConvert(demTile*100, multibandtile._2.cellType).toArrayTile(),
                    safeConvert(aotTile*100,multibandtile._2.cellType).toArrayTile(),
                    safeConvert(cwvTile*100,multibandtile._2.cellType).toArrayTile()
                  ))
                else 
                  result
                
              }
            )
        }

      }),
      datacube.metadata
    )

  }

  private def correctTile(multibandtile: (SpaceTimeKey, MultibandTile), bandIds: util.List[String], szaTile: Tile, vzaTile: Tile, raaTile: Tile, aotTile: Tile, demTile: Tile, overrideParams: util.List[Double], sensorDescriptor: CorrectionDescriptor, cwvProvider: CWVProvider, sentinel2: Boolean) = {

    // pre-scale
    val prescaled = multibandtile._2.mapBands((b, tile) => {
      // the idea is that bands containing B01-B19 and B8A are sent for correction, the rest (angles,... etc) returned as-is
      // note that the descriptor's correct() method can still return the same value for bands that is B**, if those don't need correction 
      val bandName = bandIds.get(b)
      bandName match {
        case SpectralBand(pattern) => {
          val bandIdx=sensorDescriptor.getBandFromName(pattern)
          safeConvert(tile,FloatConstantNoDataCellType).combineDouble(szaTile){
            (src,sza) => sensorDescriptor.preScale(src, sza, multibandtile._1.time, bandIdx)
          }
        }
        case _ => safeConvert(tile,FloatConstantNoDataCellType)
      }
    })
    
    // keep cwv last because depends on the others a lot
    val cwvTile = if (overrideParams.get(5).isNaN) cwvProvider.compute((multibandtile._1,prescaled), szaTile, vzaTile, raaTile, demTile, 0.1, 0.33, bandIds, sensorDescriptor)
    else FloatConstantTile(overrideParams.get(5).toFloat, multibandtile._2.cols, multibandtile._2.rows)

//    val result = multibandtile._2.mapBands((b, tile) => {
    val result = prescaled.mapBands((b, tile) => {
      // the idea is that bands containing B01-B19 and B8A are sent for correction, the rest (angles,... etc) returned as-is
      // note that the descriptor's correct() method can still return the same value for bands that is B**, if those don't need correction 
      val bandName = bandIds.get(b)
      bandName match {
        case SpectralBand(pattern) => {
          val bandIdx=sensorDescriptor.getBandFromName(pattern)
          val resultTile: Tile = MultibandTile(
            safeConvert(tile, FloatConstantNoDataCellType),
            safeConvert(aotTile, FloatConstantNoDataCellType),
            safeConvert(demTile, FloatConstantNoDataCellType),
            szaTile,
            vzaTile,
            raaTile,
            cwvTile
          ).combineDouble(0, 1, 2, 3, 4, 5, 6) { (refl, aot, dem, sza, vza, raa, cwv) =>
            // Do not let NaN angle inputs turn into zero reflectance via toInt.
            if (sentinel2 && (isNoData(refl) || isNoData(sza) || isNoData(vza) || isNoData(raa))) Double.NaN
            else if (refl != NODATA) {
              val corrected = sensorDescriptor.correct(pattern, bandIdx, multibandtile._1.time, refl, sza, vza, raa, dem, aot, cwv, overrideParams.get(6), 0)
              // For very low TOA reflectances, some algorithms (SMAC, ICOR) can return negative values.
              (if (corrected < 0.0) 0.0 else corrected).toInt.toDouble
            } else NODATA
          }
          safeConvert(resultTile, multibandtile._2.cellType)
        }
        case _ => safeConvert(tile, multibandtile._2.cellType)
      }
    })
    
    // this is for debug, turn it off in production!
    if (false) {
      val inputt=multibandtile._2.bands ++ Vector( szaTile,vzaTile,raaTile,aotTile,demTile,cwvTile )
      val inputn=bandIds.asScala.toVector ++ Vector( "sza","vza","raa","aot","dem","cwv"  )
      val resultt=result.bands
      val resultn=bandIds.asScala.toVector
      println("--- CHECKING PART ---: "+multibandtile._1.toString)
      for (i <- inputt.indices)  println("IN_("+i.toString+") "+inputn(i)+ ": "+safeConvert(inputt(i), FloatConstantNoDataCellType).resample(1, 1, Average).getDouble(0,0).toString)
      for (i <- resultt.indices) println("OUT("+i.toString+") "+resultn(i)+": "+safeConvert(resultt(i),FloatConstantNoDataCellType).resample(1, 1, Average).getDouble(0,0).toString)
    }
    
    (cwvTile, result)
  }
  
	def findCaseInsensitive(where: java.util.List[String], what: List[String]) : Int = {
		var idx : Int = -1
		for( i:Int <- 0 until where.size()) {
  		for( j:String <- what) {
	  		if (where.get(i).toLowerCase().equals(j.toLowerCase())) {
		 		   idx=i
	  		}
			}
		}
		return idx
	}  
  
}

object AtmosphericCorrection {
  private val SpectralBand = ".*(B[018][0-9A]).*".r

  private[icor] final class Sentinel2Angles(bandIds: Seq[String], sza: Double, vza: Double, raa: Double)
    extends Serializable {

    private val reflectanceBands = bandIds.indices.filter(i => SpectralBand.pattern.matcher(bandIds(i)).matches())
    private val indices = bandIds.iterator.map(_.toLowerCase(Locale.ROOT)).zipWithIndex.toMap
    private def candidates(names: String*): Seq[Int] = names.flatMap(name => indices.get(name.toLowerCase(Locale.ROOT)))

    private val sunZenith = candidates("sunZenithAngles", "sza", "sunZenithMean")
    private val sunAzimuth = candidates("sunAzimuthAngles", "saa", "sunAzimuthMean")
    private val viewZenith = candidates("viewZenithAngles", "vza", "viewZenithMean")
    private val viewAzimuth = candidates("viewAzimuthAngles", "vaa", "viewAzimuthMean")
    private val viewPairs = Seq(
      "viewZenithAngles" -> "viewAzimuthAngles",
      "vza" -> "vaa",
      "viewZenithMean" -> "viewAzimuthMean",
      // Preserve mixed names accepted by the old lookup, without mixing canonical per-pixel and mean bands.
      "vza" -> "viewAzimuthMean",
      "viewZenithMean" -> "vaa"
    ).flatMap { case (zenith, azimuth) =>
      for {
        z <- indices.get(zenith.toLowerCase(Locale.ROOT))
        a <- indices.get(azimuth.toLowerCase(Locale.ROOT))
      } yield (z, a)
    }

    def hasNoReflectance(tile: MultibandTile): Boolean =
      tile.isInstanceOf[EmptyMultibandTile] ||
        (reflectanceBands.nonEmpty && reflectanceBands.forall(i => !hasValidPixel(tile.band(i))))

    def select(key: SpaceTimeKey, tile: MultibandTile): (Tile, Tile, Tile, Tile) = {
      def missing(angle: String, candidatesPresent: Boolean, help: String): Nothing = {
        val problem = if (candidatesPresent) "No usable" else "Missing"
        throw new IllegalArgumentException(
          s"$problem Sentinel-2 $angle at $key. Loaded bands: ${bandIds.mkString(", ")}. $help"
        )
      }
      def constant(value: Double): Tile = FloatConstantTile(value.toFloat, tile.cols, tile.rows)
      def converted(band: Tile): Tile = safeConvert(band, FloatConstantNoDataCellType)
      def selectOne(indices: Seq[Int], angle: String, mean: String, overrideName: String): Tile = {
        val selected = indices.iterator.map(tile.band).find(band => hasValidPixel(band))
        converted(selected.getOrElse(missing(angle, indices.nonEmpty, s"Load $mean or supply the $overrideName override.")))
      }

      val sunZenithTile = if (sza.isNaN) selectOne(sunZenith, "sun zenith", "sunZenithMean", "sza") else constant(sza)
      val sunAzimuthTile = if (raa.isNaN) selectOne(sunAzimuth, "sun azimuth", "sunAzimuthMean", "raa") else constant(raa)
      val (viewZenithTile, viewAzimuthTile) = if (vza.isNaN && raa.isNaN) {
        val selected = viewPairs.iterator.map { case (z, a) => (tile.band(z), tile.band(a)) }
          .find { case (z, a) => hasValidPixel(z, Some(a)) }
        val (zenith, azimuth) = selected.getOrElse(missing("view angle pair", viewPairs.nonEmpty,
          "Load viewZenithMean and viewAzimuthMean, or supply the vza and raa overrides."))
        (converted(zenith), converted(azimuth))
      } else {
        (
          if (vza.isNaN) selectOne(viewZenith, "view zenith", "viewZenithMean", "vza") else constant(vza),
          if (raa.isNaN) selectOne(viewAzimuth, "view azimuth", "viewAzimuthMean", "raa") else constant(0.0)
        )
      }
      (sunZenithTile, viewZenithTile, sunAzimuthTile, viewAzimuthTile)
    }

    private def hasValidPixel(first: Tile, second: Option[Tile] = None): Boolean = {
      def emptyConstant(tile: Tile): Boolean = tile.isInstanceOf[ConstantTile] && isNoData(tile.getDouble(0, 0))
      if (emptyConstant(first) || second.exists(emptyConstant)) return false

      var row = 0
      while (row < first.rows) {
        var col = 0
        while (col < first.cols) {
          if (isData(first.getDouble(col, row)) && second.forall(tile => isData(tile.getDouble(col, row)))) return true
          col += 1
        }
        row += 1
      }
      false
    }
  }
}
