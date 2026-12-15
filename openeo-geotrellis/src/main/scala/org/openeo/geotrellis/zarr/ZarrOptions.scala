package org.openeo.geotrellis.zarr

import org.openeo.geotrellis.FormatOptions
import org.openeo.geotrellis.sharding.{ShardInfo, ShardPlan}

import java.util
import scala.jdk.CollectionConverters._

object ZarrOptions {
  val DefaultShardSizeT: Int = 1
  val DefaultShardSizeY: Int = 4096
  val DefaultShardSizeX: Int = 4096
  val DefaultChunkSizeT: Int = 1

  private val ValidDimensions: Set[String] = Set("t", "y", "x")

  private[zarr] def parseDimensionSizes(sizes: util.Map[String, _], optionName: String): Map[String, Int] = {
    if (sizes == null) {
      return Map.empty
    }
    val parsed = scala.collection.mutable.Map.empty[String, Int]
    sizes.asScala.foreach { case (rawKey, rawVal) =>
      if (rawKey == null) {
        throw new IllegalArgumentException(s"save_result zarr: $optionName contains a null dimension name")
      }
      val key = rawKey match {
        case "time" => "t"
        case other => other
      }
      if (!ValidDimensions.contains(key)) {
        throw new IllegalArgumentException(
          s"save_result zarr: unsupported dimension '$rawKey' in $optionName (expected 't', 'x', or 'y')")
      }
      if (parsed.contains(key)) {
        throw new IllegalArgumentException(
          s"save_result zarr: duplicate dimension '$key' in $optionName")
      }
      val intVal = rawVal match {
        case n: java.lang.Integer => n.intValue()
        case n: java.lang.Short => n.intValue()
        case n: java.lang.Byte => n.intValue()
        case n: java.lang.Long if n.longValue() <= Int.MaxValue && n.longValue() >= Int.MinValue => n.intValue()
        case other =>
          throw new IllegalArgumentException(
            s"save_result zarr: $optionName value for dimension '$rawKey' must be a positive integer, got $other")
      }
      if (intVal <= 0) {
        throw new IllegalArgumentException(
          s"save_result zarr: $optionName value for dimension '$rawKey' must be positive, got $intVal")
      }
      parsed(key) = intVal
    }
    parsed.toMap
  }
}

class ZarrOptions extends FormatOptions {
  var bandNames = Array.fill(1)("Undefined")
  var numberBands = 1

  /** Per-dimension shard sizes keyed by `"t"`, `"y"`, `"x"`. Unset dimensions use defaults (t=1, y=4096, x=4096). */
  var shardSize: Map[String, Int] = Map.empty

  /** Per-dimension inner chunk sizes keyed by `"t"`, `"y"`, `"x"`. Unset dimensions default to t=1 and the RDD tile size. */
  var chunkSize: Map[String, Int] = Map.empty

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
   * When set on [[ZarrWriter.initZarr]], shards write directly to their final shard coordinates without staging.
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

  def setBands(nBands: Int, names: util.ArrayList[String]): Unit = {
    this.numberBands = nBands
    this.bandNames =
      if (names.size() == nBands) {
        names.asScala.toArray[String]
      } else {
        Array.fill(nBands)("Undefined")
      }
  }

  def setBands(nBands: Int): Unit = {
    this.numberBands = nBands
    this.bandNames = Array.fill(nBands)("Undefined")
  }

  def setShardSize(sizes: util.Map[String, _]): Unit = {
    this.shardSize = ZarrOptions.parseDimensionSizes(sizes, "shard_size")
  }

  def setShardSize(t: Int, y: Int, x: Int): Unit = {
    validatePositive("shard_size", "t", t)
    validatePositive("shard_size", "y", y)
    validatePositive("shard_size", "x", x)
    this.shardSize = Map("t" -> t, "y" -> y, "x" -> x)
  }

  def setShardSize(y: Int, x: Int): Unit = {
    validatePositive("shard_size", "y", y)
    validatePositive("shard_size", "x", x)
    this.shardSize = Map("y" -> y, "x" -> x)
  }

  def setChunkSize(sizes: util.Map[String, _]): Unit = {
    this.chunkSize = ZarrOptions.parseDimensionSizes(sizes, "chunk_size")
  }

  def setChunkSize(t: Int, y: Int, x: Int): Unit = {
    validatePositive("chunk_size", "t", t)
    validatePositive("chunk_size", "y", y)
    validatePositive("chunk_size", "x", x)
    this.chunkSize = Map("t" -> t, "y" -> y, "x" -> x)
  }

  def setChunkSize(y: Int, x: Int): Unit = {
    validatePositive("chunk_size", "y", y)
    validatePositive("chunk_size", "x", x)
    this.chunkSize = Map("y" -> y, "x" -> x)
  }

  private def validatePositive(optionName: String, dim: String, value: Int): Unit = {
    if (value <= 0) {
      throw new IllegalArgumentException(
        s"save_result zarr: $optionName value for dimension '$dim' must be positive, got $value")
    }
  }
}
