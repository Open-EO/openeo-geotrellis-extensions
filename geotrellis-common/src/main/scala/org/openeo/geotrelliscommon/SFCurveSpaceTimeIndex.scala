package org.openeo.geotrelliscommon
import geotrellis.layer.SpaceTimeKey
import geotrellis.spark.partition.PartitionerIndex
import org.openeo.geotrelliscommon.zcurve.SfCurveZSpaceTimeKeyIndex

class SFCurveSpaceTimeIndex(val keyIndex:SfCurveZSpaceTimeKeyIndex, spatialReduction: Int = 8) extends PartitionerIndex[SpaceTimeKey]  {

  import geotrellis.layer.SpaceTimeKey

  def toIndex(key: SpaceTimeKey): BigInt = keyIndex.toIndex(key) >> spatialReduction

  def indexRanges(keyRange: (SpaceTimeKey, SpaceTimeKey)): Seq[(BigInt, BigInt)] = {
    val originalRanges = keyIndex.indexRanges(keyRange)

    val mappedRanges = originalRanges.map { case (start, end) => (start >> spatialReduction, end >> spatialReduction) }

    val distinct = mappedRanges.distinct
    var previousEnd: BigInt = null

    //filter out regions that only span 1 value, and are already included in another region, so basically duplicates
    var lookAheadIndex = 0
    val filtered = distinct.filter { case (start, end) =>
      lookAheadIndex += 1
      try {
        if (start == previousEnd && start == end) {
          false
        } else if (lookAheadIndex < distinct.size && start == end && distinct(lookAheadIndex)._1 == end) {
          false
        } else {
          true
        }
      } finally {
        previousEnd = end
      }
    }
    return filtered
  }
}