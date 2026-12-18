package org.openeo.geotrellissentinelhub

import geotrellis.raster.{CellType, FloatUserDefinedNoDataCellType, UShortConstantNoDataCellType}

import scala.language.implicitConversions

object SampleType extends Enumeration {
  type SampleType = Value

  private[geotrellissentinelhub] case class SampleTypeVal(cellType: CellType) extends super.Val
  implicit def valueToVal(x: Value): SampleTypeVal = x.asInstanceOf[SampleTypeVal]

  val UINT16: SampleType = SampleTypeVal(UShortConstantNoDataCellType)
  val FLOAT32: SampleType = SampleTypeVal(FloatUserDefinedNoDataCellType(0))
}
