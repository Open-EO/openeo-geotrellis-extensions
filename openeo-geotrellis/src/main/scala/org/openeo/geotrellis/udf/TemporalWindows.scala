package org.openeo.geotrellis.udf

import java.time.temporal.ChronoUnit
import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}
import java.util
import scala.jdk.CollectionConverters._

/**
 * Temporal windows to group instants by, e.g. for `apply_neighborhood` with a temporal size "P1M" and overlap "P5D".
 * Windows are identified by an index, which can be negative.
 *
 * All instants are in milliseconds since the epoch (1970-01-01T00:00:00Z, UTC), like `SpaceTimeKey.instant`.
 */
trait TemporalWindows extends Serializable {

  /** Does any window extend beyond its bounds (i.e. is there a temporal overlap)? */
  def hasOverlap: Boolean

  /** Start of window `i` (inclusive, without overlap) in epoch millis. */
  def start(i: Long): Long

  /**
   * Is `instant` in window `i`, without overlap?
   *
   * @param instant Instant in epoch millis (like `SpaceTimeKey.instant`).
   */
  def contains(i: Long, instant: Long): Boolean

  /**
   * Indices of all windows whose range, including the overlap, contains `instant`.
   * With a temporal overlap, an instant can be in multiple (consecutive) windows.
   *
   * @param instant Instant in epoch millis (like `SpaceTimeKey.instant`).
   * @return Ascending window indices, empty if `instant` is not in any (extended) window.
   */
  def indices(instant: Long): Seq[Long]
}

/**
 * Consecutive, half-open windows `[bound(i), bound(i+1))` for every (also negative) window index `i`,
 * with `bound(i) = anchor + i * size`, each extended with a temporal overlap to
 * `[bound(i) - overlap, bound(i+1) + overlap)`. The windows are computed on the fly,
 * so every instant is in a window (also outside the time range of a layer's metadata).
 *
 * Durations (size and overlap) consist of calendar months and a fixed part (days, hours, minutes, seconds),
 * e.g. 13 months and 1 day for "P1Y1M1D". Like Python's `dateutil.relativedelta` (see `TemporalWindows` in
 * `openeogeotrellis.util.temporal_windows`), adding a duration first adds the months, clamping the day to the end of
 * the month (e.g. 2017-01-31 plus a month is 2017-02-28), and then the fixed part.
 *
 * @param anchorMicros  Start of window 0 in microseconds since the epoch (UTC).
 * @param sizeMonths    Calendar months of the window size.
 * @param sizeMicros    Fixed part of the window size in microseconds.
 * @param overlapMonths Calendar months of the temporal overlap (0 without overlap).
 * @param overlapMicros Fixed part of the temporal overlap in microseconds (0 without overlap).
 */
class CalendarTemporalWindows(val anchorMicros: Long, val sizeMonths: Int, val sizeMicros: Long,
                              val overlapMonths: Int = 0, val overlapMicros: Long = 0L) extends TemporalWindows {
  import CalendarTemporalWindows._

  require(
    sizeMonths >= 0 && sizeMicros >= 0 && (sizeMonths > 0 || sizeMicros > 0),
    s"window size must be positive, but got ${format(sizeMonths, sizeMicros)}"
  )
  require(overlapMonths >= 0 && overlapMicros >= 0, s"overlap must not be negative, but got ${format(overlapMonths, overlapMicros)}")

  override val hasOverlap: Boolean = overlapMonths > 0 || overlapMicros > 0

  // Upper limit of the shift by the overlap (a month has at most 31 days).
  private val maxOverlapMicros: Long = overlapMonths * MaxMonthMicros + overlapMicros
  // To estimate the window of an instant.
  private val averageSizeMicros: Long = sizeMonths * AverageMonthMicros + sizeMicros

  /** Start of window `i` in epoch micros (strictly increasing in `i`). */
  private def bound(i: Long): Long = plus(anchorMicros, i * sizeMonths, i * sizeMicros)

  /** Index of the window (without overlap) containing an instant in epoch micros. */
  private def index(micros: Long): Long = {
    // The estimate is exact without months, otherwise off by at most a few windows.
    var i = Math.floorDiv(micros - anchorMicros, averageSizeMicros)
    while (bound(i) > micros) i -= 1
    while (bound(i + 1) <= micros) i += 1
    i
  }

  override def start(i: Long): Long = ceilMillis(bound(i))

  override def contains(i: Long, instant: Long): Boolean = {
    val micros = instant * 1000
    bound(i) <= micros && micros < bound(i + 1)
  }

  override def indices(instant: Long): Seq[Long] = {
    val micros = instant * 1000
    if (!hasOverlap) {
      Seq(index(micros))
    } else {
      // Calendar-month shifts clamp at month ends (e.g. 30 and 31 March minus a month are both 28 February),
      // so the extended windows are not necessarily sorted: check all candidates.
      (index(micros - maxOverlapMicros) to index(micros + maxOverlapMicros)).filter(i =>
        plus(bound(i), -overlapMonths, -overlapMicros) <= micros &&
          micros < plus(bound(i + 1), overlapMonths, overlapMicros)
      )
    }
  }

  override def toString: String =
    s"CalendarTemporalWindows(anchor=${Instant.EPOCH.plus(anchorMicros, ChronoUnit.MICROS)}," +
      s" size=${format(sizeMonths, sizeMicros)}, overlap=${format(overlapMonths, overlapMicros)})"
}

object CalendarTemporalWindows {
  private val MicrosPerSecond = 1000000L
  private val MaxMonthMicros: Long = 31L * 24 * 3600 * MicrosPerSecond
  // Average month of the Gregorian calendar (30.436875 days).
  private val AverageMonthMicros: Long = 2629746L * MicrosPerSecond

  /** `micros` (epoch micros) plus `months` calendar months (clamping the day to the end of the month), plus `fixedMicros`. */
  private def plus(micros: Long, months: Long, fixedMicros: Long): Long = {
    val shifted =
      if (months == 0) micros
      else {
        val dateTime = LocalDateTime
          .ofEpochSecond(
            Math.floorDiv(micros, MicrosPerSecond), (Math.floorMod(micros, MicrosPerSecond) * 1000).toInt, ZoneOffset.UTC
          )
          .plusMonths(months)
        dateTime.toEpochSecond(ZoneOffset.UTC) * MicrosPerSecond + dateTime.getNano / 1000
      }
    shifted + fixedMicros
  }

  /** Round up: an instant in whole millis `t` is `>=` (or `<`) `micros` iff it is `>=` (or `<`) the result. */
  private def ceilMillis(micros: Long): Long = -Math.floorDiv(-micros, 1000L)

  private def format(months: Long, micros: Long): String = s"${months}M+${Duration.of(micros, ChronoUnit.MICROS)}"
}

/**
 * `n` consecutive, half-open temporal windows `[bounds(i), bounds(i+1))`, each extended with a temporal overlap
 * to `[extendedStarts(i), extendedEnds(i))`. Instants before `bounds(0)` or after `bounds(n)` are not in any window.
 *
 * Deprecated: kept for the list-based `Udf.runUserCodeSpatioTemporalWindowsWithBands`,
 * use [[CalendarTemporalWindows]] instead.
 *
 * @param bounds         `n + 1` strictly increasing window bounds: window `i` starts at `bounds(i)` (inclusive)
 *                       and ends at `bounds(i+1)` (exclusive), e.g. the first instant of every month for "P1M".
 * @param extendedStarts `n` inclusive window starts including the overlap: `bounds(i)` minus the temporal overlap
 *                       (equal to `bounds(i)` without overlap). Not necessarily monotonic: subtracting a calendar-month
 *                       overlap clamps at month ends.
 * @param extendedEnds   `n` exclusive window ends including the overlap: `bounds(i+1)` plus the temporal overlap
 *                       (equal to `bounds(i+1)` without overlap). Not necessarily monotonic, see `extendedStarts`.
 */
class ExplicitTemporalWindows(val bounds: Array[Long], val extendedStarts: Array[Long], val extendedEnds: Array[Long])
  extends TemporalWindows {
  require(bounds.length >= 2, s"at least 2 window bounds required, but got ${bounds.length}")
  require(
    extendedStarts.length == bounds.length - 1 && extendedEnds.length == bounds.length - 1,
    s"expected ${bounds.length - 1} extended window starts and ends," +
      s" but got ${extendedStarts.length} and ${extendedEnds.length}"
  )

  override val hasOverlap: Boolean =
    !(extendedStarts sameElements bounds.init) || !(extendedEnds sameElements bounds.tail)

  /** Number of windows `n`. */
  def size: Int = bounds.length - 1

  /** @param i Window index, `0 <= i < size`. */
  override def start(i: Long): Long = bounds(i.toInt)

  /** @param i Window index, `0 <= i < size`. */
  override def contains(i: Long, instant: Long): Boolean = bounds(i.toInt) <= instant && instant < bounds(i.toInt + 1)

  // Calendar-month shifts clamp at month ends (e.g. 30 and 31 March minus a month are both 28 February),
  // so the extended starts/ends are not necessarily sorted. These monotonic envelopes bound the candidate windows.
  private val startsSuffixMin: Array[Long] = extendedStarts.scanRight(Long.MaxValue)(math.min).init
  private val endsPrefixMax: Array[Long] = extendedEnds.scanLeft(Long.MinValue)(math.max).tail

  override def indices(instant: Long): Seq[Long] = {
    val first = ExplicitTemporalWindows.countAtMost(endsPrefixMax, instant)
    val last = ExplicitTemporalWindows.countAtMost(startsSuffixMin, instant) - 1
    (first to last).filter(i => extendedStarts(i) <= instant && instant < extendedEnds(i)).map(_.toLong)
  }

  override def toString: String =
    s"ExplicitTemporalWindows($size windows from ${Instant.ofEpochMilli(bounds.head)} to ${Instant.ofEpochMilli(bounds.last)}," +
      s" overlap=$hasOverlap)"
}

object ExplicitTemporalWindows {

  /**
   * Factory for calls from Python (Py4J), with the same arguments as the [[ExplicitTemporalWindows]] constructor
   * (epoch millis). Py4J converts Python ints to `java.lang.Integer` or `java.lang.Long`, depending on their size,
   * so any `Number` is accepted.
   */
  def apply(bounds: util.List[_], extendedStarts: util.List[_], extendedEnds: util.List[_]): ExplicitTemporalWindows = {
    def toLongs(values: util.List[_]): Array[Long] = values.asScala.map(_.asInstanceOf[Number].longValue()).toArray
    new ExplicitTemporalWindows(toLongs(bounds), toLongs(extendedStarts), toLongs(extendedEnds))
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
