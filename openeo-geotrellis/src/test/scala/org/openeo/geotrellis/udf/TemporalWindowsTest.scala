package org.openeo.geotrellis.udf

import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.Test

import java.time.Instant
import java.util

class TemporalWindowsTest {

  private def ms(iso: String): Long = Instant.parse(iso).toEpochMilli

  private val bounds = Array(ms("2017-09-01T00:00:00Z"), ms("2017-10-01T00:00:00Z"), ms("2017-11-01T00:00:00Z"))

  private val withoutOverlap = new TemporalWindows(bounds, bounds.init, bounds.tail)

  // Overlap of 5 days: window 0 is [2017-08-27, 2017-10-06), window 1 is [2017-09-26, 2017-11-06)
  private val withOverlap = new TemporalWindows(
    bounds,
    Array(ms("2017-08-27T00:00:00Z"), ms("2017-09-26T00:00:00Z")),
    Array(ms("2017-10-06T00:00:00Z"), ms("2017-11-06T00:00:00Z")),
  )

  @Test
  def testBasics(): Unit = {
    assertEquals(2, withoutOverlap.size)
    assertEquals(bounds(1), withoutOverlap.start(1))
    assertFalse(withoutOverlap.hasOverlap)
    assertTrue(withOverlap.hasOverlap)
  }

  @Test
  def testInvalid(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => new TemporalWindows(bounds.take(1), Array(), Array()))
    assertThrows(classOf[IllegalArgumentException], () => new TemporalWindows(bounds, bounds, bounds.tail))
  }

  @Test
  def testIndicesWithoutOverlap(): Unit = {
    assertEquals(Seq(0), withoutOverlap.indices(ms("2017-09-01T00:00:00Z")))
    assertEquals(Seq(0), withoutOverlap.indices(ms("2017-09-30T23:59:59.999Z")))
    assertEquals(Seq(1), withoutOverlap.indices(ms("2017-10-01T00:00:00Z")))
    assertEquals(Seq(), withoutOverlap.indices(ms("2017-08-31T23:59:59.999Z")))
    assertEquals(Seq(), withoutOverlap.indices(ms("2017-11-01T00:00:00Z")))
  }

  @Test
  def testIndicesWithOverlap(): Unit = {
    assertEquals(Seq(), withOverlap.indices(ms("2017-08-26T23:59:59.999Z")))
    assertEquals(Seq(0), withOverlap.indices(ms("2017-08-27T00:00:00Z")))
    assertEquals(Seq(0), withOverlap.indices(ms("2017-09-25T23:00:00Z")))
    assertEquals(Seq(0, 1), withOverlap.indices(ms("2017-09-26T00:00:00Z")))
    assertEquals(Seq(0, 1), withOverlap.indices(ms("2017-10-05T23:59:59.999Z")))
    assertEquals(Seq(1), withOverlap.indices(ms("2017-10-06T00:00:00Z")))
    assertEquals(Seq(), withOverlap.indices(ms("2017-11-06T00:00:00Z")))
  }

  @Test
  def testContains(): Unit = {
    for (windows <- Seq(withoutOverlap, withOverlap)) {
      assertTrue(windows.contains(0, ms("2017-09-01T00:00:00Z")))
      assertFalse(windows.contains(0, ms("2017-10-01T00:00:00Z")))
      assertFalse(windows.contains(1, ms("2017-09-30T23:00:00Z")))
      assertTrue(windows.contains(1, ms("2017-10-01T00:00:00Z")))
      assertFalse(windows.contains(1, ms("2017-11-01T00:00:00Z")))
    }
  }

  @Test
  def testFromPy4j(): Unit = {
    // Py4J converts small Python ints to Integer and large ones to Long
    val windows = TemporalWindows(
      util.Arrays.asList[Any](0, 10L, 20L), util.Arrays.asList[Any](-5, 5L), util.Arrays.asList[Any](15L, 25L)
    )
    assertEquals(Seq(0L, 10L, 20L), windows.bounds.toSeq)
    assertEquals(Seq(0, 1), windows.indices(7L))
    assertTrue(windows.hasOverlap)
  }
}
