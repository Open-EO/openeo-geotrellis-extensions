package org.openeo.geotrellis.sharding

import geotrellis.raster.CellType

/**
 * The result of writing one shard (see [[ShardPlan]]) of a single output that is written shard by shard.
 *
 * The output is written in three steps:
 *  1. Leader: shards are written one by one without a reference, until one has data. That shard initialises the output
 *     (`initialisedOutput`), which fixes its cell type, bands and time axis. The shards before it have no data and
 *     write nothing.
 *  2. Followers: the result of the leader is the reference of all other shards, which are written in parallel.
 *     They are validated against it (cell type and bands) and write their tiles on its time axis.
 *  3. The output is finalized from the result of the leader, if the format needs that.
 *
 * The result of a follower repeats the values of the leader, but for `initialisedOutput` and `tilesWritten`.
 * Formats add what they need to finalize the output, see [[org.openeo.geotrellis.zarr.ZarrShardResult]].
 */
trait ShardResult {

  /** Cell type of the output; followers have to have a compatible one, as far as the format is concerned. */
  def cellType: CellType

  /** Band order of the output; followers have to have the same. */
  def bandNames: Array[String]

  /** Whether the output has a time dimension. */
  def hasTimeDimension: Boolean

  /**
   * Instants (epoch milliseconds) of the time dimension, taken from the data of the leader;
   * a follower with an instant that is not on it fails.
   */
  def timeAxis: Array[Long]

  /** Whether this shard initialised the output (it is the leader). */
  def initialisedOutput: Boolean

  /** Number of tiles this shard wrote. */
  def tilesWritten: Long

  /** Whether this shard wrote no tiles. */
  def isEmpty: Boolean = tilesWritten == 0

  /** Position of each instant of [[timeAxis]]. */
  private[geotrellis] def timeIndex: Map[Long, Int] = timeAxis.zipWithIndex.toMap

  override def toString = s"${getClass.getSimpleName}($cellType, ${timeAxis.length} instants, $tilesWritten tiles, initialisedOutput=$initialisedOutput)"
}
