package org.openeo.geotrellis.udf

import java.time.temporal.ChronoUnit
import java.time.{Duration, Instant, LocalDateTime, ZoneOffset}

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
   * Start of the window (without overlap) containing `instant`, in epoch millis.
   *
   * @param instant Instant in epoch millis (like `SpaceTimeKey.instant`).
   */
  def windowStart(instant: Long): Long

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
   * @return Ascending window indices.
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

  override def windowStart(instant: Long): Long = start(index(instant * 1000))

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
