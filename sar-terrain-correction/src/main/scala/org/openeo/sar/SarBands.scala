package org.openeo.sar

import org.openeo.sar.metadata.Polarisation

/** The fixed band layout of an [[org.openeo.sar.raster.S1GrdRasterSource]], independent of the polarisations of
 *  the scene and of the processing config, so that scenes of different product types (e.g. VV/VH and HH/HV) line
 *  up band by band:
 *
 *    VV, VH, HH, HV, mask, contributing_area, local_incidence_angle, ellipsoid_incidence_angle,
 *    shadow_layover_mask, rtc_method
 *
 *  The computed bands follow the order of the corresponding `sar_backscatter` arguments, followed by the
 *  back-end specific ones. Bands not computed for a scene (a polarisation it lacks, a band not enabled by the
 *  config) read as NaN.
 *
 *  The backend itself produces a compact, config-dependent layout (see [[SarProcessingConfig.bandCount]]);
 *  [[backendIndex]] maps between the two. */
object SarBands {
  val MaskBand = "mask"
  val ContributingAreaBand = "contributing_area"
  val LocalIncidenceAngleBand = "local_incidence_angle"
  val EllipsoidIncidenceAngleBand = "ellipsoid_incidence_angle"
  val ShadowLayoverBand = "shadow_layover_mask"
  val RtcMethodBand = "rtc_method"

  val Polarisations: Seq[Polarisation] = Seq(Polarisation.VV, Polarisation.VH, Polarisation.HH, Polarisation.HV)

  /** Bands computed in addition to the polarisations, in layout order. */
  val ComputedBandNames: Seq[String] = Seq(MaskBand, ContributingAreaBand, LocalIncidenceAngleBand,
    EllipsoidIncidenceAngleBand, ShadowLayoverBand, RtcMethodBand)

  val Names: IndexedSeq[String] = (Polarisations.map(_.code.toUpperCase) ++ ComputedBandNames).toIndexedSeq

  def count: Int = Names.size

  def isComputedBand(bandName: String): Boolean =
    Option(bandName).exists(n => ComputedBandNames.contains(n.toLowerCase))

  def indexOf(pol: Polarisation): Int = Polarisations.indexOf(pol)

  def indexOf(bandName: String): Option[Int] =
    Option(bandName).map(n => Names.indexWhere(_.equalsIgnoreCase(n))).filter(_ >= 0)

  /** Index, within the backend output for `scenePolarisations` and `config`, of the band at `band` in this layout;
   *  None if the backend does not compute it. */
  def backendIndex(band: Int, scenePolarisations: Seq[Polarisation], config: SarProcessingConfig): Option[Int] = {
    val nPols = scenePolarisations.size
    val ellipsoid = if (config.ellipsoidIncidenceAngle) 1 else 0
    val local = if (config.localIncidenceAngle) 1 else 0
    val mask = nPols + ellipsoid + local
    def when(enabled: Boolean, index: => Int) = if (enabled) Some(index) else None

    Names.lift(band).map(_.toLowerCase) match {
      case Some(MaskBand) => Some(mask)
      case Some(ContributingAreaBand) => None
      case Some(LocalIncidenceAngleBand) => when(config.localIncidenceAngle, nPols + ellipsoid)
      case Some(EllipsoidIncidenceAngleBand) => when(config.ellipsoidIncidenceAngle, nPols)
      case Some(ShadowLayoverBand) => when(config.shadowLayoverMask, mask + 1)
      case Some(RtcMethodBand) => when(config.rtcMethodBand, config.bandCount(nPols) - 1)
      case Some(_) => Some(scenePolarisations.indexOf(Polarisations(band))).filter(_ >= 0)
      case None => None
    }
  }
}
