package org.openeo.geotrellis.zarr
import org.openeo.geotrellis.FormatOptions
import org.openeo.geotrellis.sharding.{ShardInfo, ShardPlan}

import java.util
import scala.jdk.CollectionConverters._

class ZarrOptions extends FormatOptions {
  var bandNames = Array.fill(1)("Undefined")
  var numberBands = 1

  /** Only used when writing a single shard of a larger output, see [[ZarrWriter.saveZarrShard]]. */
  var shardPlan: Option[ShardPlan] = Option.empty
  var shard: Option[ShardInfo] = Option.empty
  /**
   * Result of the shard (or [[ZarrWriter.initZarr]] call) that initialised the store; if set, this shard validates
   * against it instead of initialising. Driver side only: it is not meant to be shipped to executors.
   */
  @transient var reference: Option[ZarrShardResult] = Option.empty
  /**
   * Pre-known global time axis (sorted distinct epoch milliseconds) for sharded writes.
   * When set on [[ZarrWriter.initZarr]], shards write directly to their final chunk coordinates without staging.
   * Driver side only: it is not meant to be shipped to executors.
   */
  @transient var timeAxis: Option[Array[Long]] = Option.empty

  def setShardPlan(plan: ShardPlan): Unit = {
    shardPlan = Option(plan)
  }

  def setShard(plan: ShardPlan, shardInfo: ShardInfo): Unit = {
    shardPlan = Option(plan)
    shard = Option(shardInfo)
  }

  def setReference(result: ZarrShardResult): Unit = {
    reference = Option(result)
  }

  def setTimeAxis(instants: Array[Long]): Unit = {
    if (instants == null || instants.isEmpty) {
      throw new IllegalArgumentException("save_result zarr: timeAxis must not be empty")
    }
    timeAxis = Some(instants.distinct.sorted)
  }

  def setTimeAxis(instants: util.List[java.lang.Long]): Unit = {
    if (instants == null || instants.isEmpty) {
      throw new IllegalArgumentException("save_result zarr: timeAxis must not be empty")
    }
    timeAxis = Some(instants.asScala.map(_.longValue()).distinct.sorted.toArray)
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
