package org.openeo.geotrellis.udf

import java.time.Instant
import java.util
import scala.jdk.CollectionConverters._

/**
 * `n` consecutive, half-open temporal windows `[bounds(i), bounds(i+1))`, each extended with a temporal overlap
 * to `[extendedStarts(i), extendedEnds(i))`.
 *
 * All `Long` values are instants in milliseconds since the epoch (1970-01-01T00:00:00Z, UTC),
 * like `SpaceTimeKey.instant`.
 * The (calendar-aware) values are computed by the caller, e.g. for `apply_neighborhood` with a temporal size "P1M"
 * and overlap "P5D" (see `TemporalWindows.to_epoch_millis` in `openeogeotrellis.util.temporal_windows`).
 *
 * @param bounds         `n + 1` strictly increasing window bounds: window `i` starts at `bounds(i)` (inclusive)
 *                       and ends at `bounds(i+1)` (exclusive), e.g. the first instant of every month for "P1M".
 * @param extendedStarts `n` inclusive window starts including the overlap: `bounds(i)` minus the temporal overlap
 *                       (equal to `bounds(i)` without overlap). Not necessarily monotonic: subtracting a calendar-month
 *                       overlap clamps at month ends.
 * @param extendedEnds   `n` exclusive window ends including the overlap: `bounds(i+1)` plus the temporal overlap
 *                       (equal to `bounds(i+1)` without overlap). Not necessarily monotonic, see `extendedStarts`.
 */
class TemporalWindows(val bounds: Array[Long], val extendedStarts: Array[Long], val extendedEnds: Array[Long])
  extends Serializable {
  require(bounds.length >= 2, s"at least 2 window bounds required, but got ${bounds.length}")
  require(
    extendedStarts.length == bounds.length - 1 && extendedEnds.length == bounds.length - 1,
    s"expected ${bounds.length - 1} extended window starts and ends," +
      s" but got ${extendedStarts.length} and ${extendedEnds.length}"
  )

  /** Does any window extend beyond its bounds (i.e. is there a temporal overlap)? */
  val hasOverlap: Boolean =
    !(extendedStarts sameElements bounds.init) || !(extendedEnds sameElements bounds.tail)

  /** Number of windows `n`. */
  def size: Int = bounds.length - 1

  /**
   * @param i Window index, `0 <= i < size`.
   * @return Start of window `i` (inclusive, without overlap) in epoch millis.
   */
  def start(i: Int): Long = bounds(i)

  /**
   * Is `instant` in window `i`, without overlap?
   *
   * @param i       Window index, `0 <= i < size`.
   * @param instant Instant in epoch millis (like `SpaceTimeKey.instant`).
   */
  def contains(i: Int, instant: Long): Boolean = bounds(i) <= instant && instant < bounds(i + 1)

  // Calendar-month shifts clamp at month ends (e.g. 30 and 31 March minus a month are both 28 February),
  // so the extended starts/ends are not necessarily sorted. These monotonic envelopes bound the candidate windows.
  private val startsSuffixMin: Array[Long] = extendedStarts.scanRight(Long.MaxValue)(math.min).init
  private val endsPrefixMax: Array[Long] = extendedEnds.scanLeft(Long.MinValue)(math.max).tail

  /**
   * Indices of all windows whose extended range `[extendedStarts(i), extendedEnds(i))` contains `instant`.
   * With a temporal overlap, an instant can be in multiple (consecutive) windows.
   *
   * @param instant Instant in epoch millis (like `SpaceTimeKey.instant`).
   * @return Ascending window indices, empty if `instant` is not in any (extended) window.
   */
  def indices(instant: Long): Seq[Int] = {
    val first = TemporalWindows.countAtMost(endsPrefixMax, instant)
    val last = TemporalWindows.countAtMost(startsSuffixMin, instant) - 1
    (first to last).filter(i => extendedStarts(i) <= instant && instant < extendedEnds(i))
  }

  override def toString: String =
    s"TemporalWindows($size windows from ${Instant.ofEpochMilli(bounds.head)} to ${Instant.ofEpochMilli(bounds.last)}," +
      s" overlap=$hasOverlap)"
}

object TemporalWindows {

  /**
   * Factory for calls from Python (Py4J), with the same arguments as the [[TemporalWindows]] constructor
   * (epoch millis). Py4J converts Python ints to `java.lang.Integer` or `java.lang.Long`, depending on their size,
   * so any `Number` is accepted.
   */
  def apply(bounds: util.List[_], extendedStarts: util.List[_], extendedEnds: util.List[_]): TemporalWindows = {
    def toLongs(values: util.List[_]): Array[Long] = values.asScala.map(_.asInstanceOf[Number].longValue()).toArray
    new TemporalWindows(toLongs(bounds), toLongs(extendedStarts), toLongs(extendedEnds))
  }

  /**
   * Number of elements in `values` that are `<= x` (like Python's `bisect.bisect_right`).
   *
   * @param values Non-decreasing instants in epoch millis.
   * @param x      Instant in epoch millis.
   */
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
