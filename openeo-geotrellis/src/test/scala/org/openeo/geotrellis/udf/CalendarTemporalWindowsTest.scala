package org.openeo.geotrellis.udf

import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Test

import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDateTime, ZoneOffset}

class CalendarTemporalWindowsTest {

  private def ms(iso: String): Long = Instant.parse(iso).toEpochMilli

  private def us(iso: String): Long = ms(iso) * 1000

  private val day = 24 * 3600 * 1000000L

  // "P1M", anchored at 2017-09-01
  private val monthly = new CalendarTemporalWindows(us("2017-09-01T00:00:00Z"), 1, 0L)

  // "P1M" with overlap "P5D": window 0 is [2017-08-27, 2017-10-06), window 1 is [2017-09-26, 2017-11-06)
  private val monthlyWithOverlap = new CalendarTemporalWindows(us("2017-09-01T00:00:00Z"), 1, 0L, 0, 5 * day)

  @Test
  def testStart(): Unit = {
    assertEquals(ms("2017-09-01T00:00:00Z"), monthly.start(0))
    assertEquals(ms("2017-10-01T00:00:00Z"), monthly.start(1))
    assertEquals(ms("2017-08-01T00:00:00Z"), monthly.start(-1))
    assertEquals(ms("2020-01-01T00:00:00Z"), monthly.start(28))
    assertEquals(ms("2017-09-01T00:00:00Z"), monthlyWithOverlap.start(0))
    assertFalse(monthly.hasOverlap)
    assertTrue(monthlyWithOverlap.hasOverlap)
  }

  @Test
  def testWindowStart(): Unit = {
    for (windows <- Seq(monthly, monthlyWithOverlap)) {
      assertEquals(ms("2017-09-01T00:00:00Z"), windows.windowStart(ms("2017-09-25T11:37:00Z")))
      assertEquals(ms("2017-10-01T00:00:00Z"), windows.windowStart(ms("2017-10-01T00:00:00Z")))
      assertEquals(ms("2017-08-01T00:00:00Z"), windows.windowStart(ms("2017-08-31T23:59:59.999Z")))
      assertEquals(ms("2020-01-01T00:00:00Z"), windows.windowStart(ms("2020-01-01T00:00:00Z")))
    }
  }

  @Test
  def testNoDriftOverManyMonths(): Unit = {
    // "P1M15D", anchored at 2017-01-01: anchor + i * size, instead of cumulatively adding the size
    val windows = new CalendarTemporalWindows(us("2017-01-01T00:00:00Z"), 1, 15 * day)
    assertEquals(ms("2017-02-16T00:00:00Z"), windows.start(1))
    assertEquals(ms("2017-03-31T00:00:00Z"), windows.start(2))
    assertEquals(ms("2016-11-16T00:00:00Z"), windows.start(-1))
  }

  @Test
  def testInvalid(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => new CalendarTemporalWindows(0L, 0, 0L))
    assertThrows(classOf[IllegalArgumentException], () => new CalendarTemporalWindows(0L, -1, day))
    assertThrows(classOf[IllegalArgumentException], () => new CalendarTemporalWindows(0L, 1, 0L, 0, -1L))
  }

  @Test
  def testIndicesWithoutOverlap(): Unit = {
    assertEquals(Seq(0L), monthly.indices(ms("2017-09-01T00:00:00Z")))
    assertEquals(Seq(0L), monthly.indices(ms("2017-09-30T23:59:59.999Z")))
    assertEquals(Seq(1L), monthly.indices(ms("2017-10-01T00:00:00Z")))
    assertEquals(Seq(-1L), monthly.indices(ms("2017-08-31T23:59:59.999Z")))
    // Also far outside the time range of a layer
    assertEquals(Seq(28L), monthly.indices(ms("2020-01-01T00:00:00Z")))
    assertEquals(Seq(-572L), monthly.indices(ms("1970-01-01T00:00:00Z")))
  }

  @Test
  def testIndicesWithOverlap(): Unit = {
    assertEquals(Seq(-1L), monthlyWithOverlap.indices(ms("2017-08-26T23:59:59.999Z")))
    assertEquals(Seq(-1L, 0L), monthlyWithOverlap.indices(ms("2017-08-27T00:00:00Z")))
    assertEquals(Seq(0L), monthlyWithOverlap.indices(ms("2017-09-25T23:00:00Z")))
    assertEquals(Seq(0L, 1L), monthlyWithOverlap.indices(ms("2017-09-26T00:00:00Z")))
    assertEquals(Seq(0L, 1L), monthlyWithOverlap.indices(ms("2017-10-05T23:59:59.999Z")))
    assertEquals(Seq(1L), monthlyWithOverlap.indices(ms("2017-10-06T00:00:00Z")))
  }

  @Test
  def testIndicesWithClampedMonthOverlap(): Unit = {
    // "PT12H" with overlap "P1M": shifting by one month clamps Jan 29-31 and Mar 29-31 to Feb 28, keeping the time
    // of day, so windows starting at 12:00 extend to Feb 28 12:00 and windows starting at 00:00 to Feb 28 00:00.
    val windows = new CalendarTemporalWindows(us("2017-03-30T00:00:00Z"), 0, day / 2, 1, 0L)
    val excluded = Set(-121L, -119L, -117L, -3L, -1L, 1L)
    assertEquals((-122L to 2L).filterNot(excluded), windows.indices(ms("2017-02-28T06:00:00Z")))
  }

  @Test
  def testContains(): Unit = {
    for (windows <- Seq(monthly, monthlyWithOverlap)) {
      assertTrue(windows.contains(0, ms("2017-09-01T00:00:00Z")))
      assertFalse(windows.contains(0, ms("2017-10-01T00:00:00Z")))
      assertFalse(windows.contains(1, ms("2017-09-30T23:00:00Z")))
      assertTrue(windows.contains(1, ms("2017-10-01T00:00:00Z")))
      assertTrue(windows.contains(-1, ms("2017-08-31T23:00:00Z")))
      assertFalse(windows.contains(1, ms("2017-11-01T00:00:00Z")))
    }
  }

  @Test
  def testSubMillisecondSize(): Unit = {
    // "PT0.0005S": window 1 is [0.5 ms, 1 ms), window 2 is [1 ms, 1.5 ms)
    val windows = new CalendarTemporalWindows(0L, 0, 500L)
    assertEquals(Seq(0L), windows.indices(0L))
    assertEquals(Seq(2L), windows.indices(1L))
    assertEquals(1L, windows.start(1)) // rounded up
    assertEquals(1L, windows.start(2))
    assertFalse(windows.contains(1, 1L))
    assertTrue(windows.contains(2, 1L))
  }

  @Test
  def testLargeIndex(): Unit = {
    val windows = new CalendarTemporalWindows(0L, 0, 1L)
    assertEquals(Seq(ms("2020-01-01T00:00:00Z") * 1000), windows.indices(ms("2020-01-01T00:00:00Z")))
  }

  /** Brute force: check every window in `-n to n` explicitly. */
  private def assertIndices(anchor: String, sizeMonths: Int, sizeMicros: Long, overlapMonths: Int, overlapMicros: Long,
                            n: Int, instants: Seq[Long]): Unit = {
    val windows = new CalendarTemporalWindows(us(anchor), sizeMonths, sizeMicros, overlapMonths, overlapMicros)
    val anchorDateTime = LocalDateTime.ofInstant(Instant.parse(anchor), ZoneOffset.UTC)
    def bound(i: Long): LocalDateTime = anchorDateTime.plusMonths(i * sizeMonths).plus(i * sizeMicros, ChronoUnit.MICROS)
    def micros(dateTime: LocalDateTime): Long = ChronoUnit.MICROS.between(Instant.EPOCH, dateTime.toInstant(ZoneOffset.UTC))
    val extended = (-n to n).map(i => (
      i.toLong,
      micros(bound(i).minusMonths(overlapMonths).minus(overlapMicros, ChronoUnit.MICROS)),
      micros(bound(i + 1).plusMonths(overlapMonths).plus(overlapMicros, ChronoUnit.MICROS)),
    ))
    for (instant <- instants) {
      val expected = extended.filter { case (_, start, end) => start <= instant * 1000 && instant * 1000 < end }.map(_._1)
      assertTrue(expected.nonEmpty)
      assertEquals(expected, windows.indices(instant), s"$windows ${Instant.ofEpochMilli(instant)}")
    }
  }

  private def instants(from: String, until: String, stepMillis: Long): Seq[Long] = ms(from) until ms(until) by stepMillis

  @Test
  def testIndicesBruteForce(): Unit = {
    val step = (7 * 3600 + 13 * 60) * 1000L + 17
    // "PT6H" with overlap "P1M": non-monotonic extended starts (2017-03-30T18:00 - P1M > 2017-03-31T00:00 - P1M)
    assertIndices("2017-03-30T00:00:00Z", 0, day / 4, 1, 0L, 600, instants("2017-01-15T00:00:00Z", "2017-06-15T00:00:00Z", step))
    // "P1M15D"
    assertIndices("2017-01-01T00:00:00Z", 1, 15 * day, 0, 0L, 50, instants("2014-01-01T00:00:00Z", "2020-01-01T00:00:00Z", step))
    // "P1Y1D" from a leap day, with overlap "P1M1D"
    assertIndices("2020-02-29T00:00:00Z", 12, day, 1, day, 10, instants("2016-01-01T00:00:00Z", "2025-01-01T00:00:00Z", step))
    // "P1M" with overlap "P2M"
    assertIndices("2017-09-01T00:00:00Z", 1, 0L, 2, 0L, 100, instants("2014-01-01T00:00:00Z", "2020-01-01T00:00:00Z", step))
    // "P10D" with overlap "P30D"
    assertIndices("2017-09-25T00:00:00Z", 0, 10 * day, 0, 30 * day, 300, instants("2016-01-01T00:00:00Z", "2019-01-01T00:00:00Z", step))
  }
}
