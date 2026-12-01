package org.openeo.geotrellis.zarr
import geotrellis.vector.Extent
import java.util
import scala.jdk.CollectionConverters._

class ZarrOptions  extends Serializable {
  var bandNames = Array.fill(1)("Undefined")
  var numberBands = 1
  var cropBounds: Option[Extent] = Option.empty[Extent]

  /** Only used when writing a single shard of a larger output, see [[ZarrWriter.saveZarrShard]]. */
  var shardPlan: Option[ZarrShardPlan] = Option.empty
  var shard: Option[ShardInfo] = Option.empty
  /**
   * Result of the shard that initialised the store; if set, this shard validates against it instead of initialising.
   * Driver side only: it is not meant to be shipped to executors.
   */
  @transient var reference: Option[ZarrShardResult] = Option.empty

  def setCropBounds(extent: Extent): Unit = {
    cropBounds = Option(extent)
  }

  def setShard(plan: ZarrShardPlan, shardInfo: ShardInfo): Unit = {
    shardPlan = Option(plan)
    shard = Option(shardInfo)
  }

  def setReference(result: ZarrShardResult): Unit = {
    reference = Option(result)
  }

  def setBands(nBands:Int, names:util.ArrayList[String]):Unit = {
    this.numberBands = nBands
    this.bandNames =
      if (names.size()==nBands) {
        names.asScala.toArray[String]
      } else {
        Array.fill(nBands)("Undefined")
      }
  }

  def setBands(nBands:Int): Unit = {
    this.numberBands = nBands
    this.bandNames = Array.fill(nBands)("Undefined")
  }

}
