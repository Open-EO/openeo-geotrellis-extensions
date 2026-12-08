package org.openeo.geotrellis.udf

import java.time.Instant
import java.util
import scala.jdk.CollectionConverters._

/**
 * Consecutive temporal windows `[bounds(i), bounds(i+1))`, each extended with a temporal overlap
 * to `[extendedStarts(i), extendedEnds(i))` (all in epoch millis, like `SpaceTimeKey.instant`).
 *
 * The (calendar-aware) bounds are computed by the caller, e.g. for `apply_neighborhood` with a temporal size "P1M"
 * and overlap "P5D". `extendedStarts` and `extendedEnds` must be non-decreasing.
 */
class TemporalWindows(val bounds: Array[Long], val extendedStarts: Array[Long], val extendedEnds: Array[Long])
  extends Serializable {
  require(bounds.length >= 2, s"at least 2 window bounds required, but got ${bounds.length}")
  require(
    extendedStarts.length == bounds.length - 1 && extendedEnds.length == bounds.length - 1,
    s"expected ${bounds.length - 1} extended window starts and ends," +
      s" but got ${extendedStarts.length} and ${extendedEnds.length}"
  )

  val hasOverlap: Boolean =
    !(extendedStarts sameElements bounds.init) || !(extendedEnds sameElements bounds.tail)

  def size: Int = bounds.length - 1

  def start(i: Int): Long = bounds(i)

  /** Is `instant` in window `i`, without overlap? */
  def contains(i: Int, instant: Long): Boolean = bounds(i) <= instant && instant < bounds(i + 1)

  /** Indices of all windows (including their overlap) containing `instant` (empty if not covered). */
  def indices(instant: Long): Range =
    TemporalWindows.countAtMost(extendedEnds, instant) until TemporalWindows.countAtMost(extendedStarts, instant)

  override def toString: String =
    s"TemporalWindows($size windows from ${Instant.ofEpochMilli(bounds.head)} to ${Instant.ofEpochMilli(bounds.last)}," +
      s" overlap=$hasOverlap)"
}

object TemporalWindows {

  /** From Py4J: Python ints arrive as `Integer` or `Long`, depending on their size. */
  def apply(bounds: util.List[_], extendedStarts: util.List[_], extendedEnds: util.List[_]): TemporalWindows = {
    def toLongs(values: util.List[_]): Array[Long] = values.asScala.map(_.asInstanceOf[Number].longValue()).toArray
    new TemporalWindows(toLongs(bounds), toLongs(extendedStarts), toLongs(extendedEnds))
  }

  /** Number of elements in the sorted `values` that are `<= x` (like Python's `bisect.bisect_right`). */
  private def countAtMost(values: Array[Long], x: Long): Int = {
    var lo = 0
    var hi = values.length
    while (lo < hi) {
      val mid = (lo + hi) >>> 1
      if (values(mid) <= x) lo = mid + 1 else hi = mid
    }
    lo
  }
}
