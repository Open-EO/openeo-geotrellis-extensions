package org.openeo.geotrellis.onnx

import ai.onnxruntime.{OnnxTensor, OrtEnvironment, OrtSession, TensorInfo}
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.nio.FloatBuffer
import java.nio.file.Paths
import java.util.concurrent._
import scala.jdk.CollectionConverters._
import scala.util.Using

class OnnxSessionCacheTest {

  private val model = Paths.get(getClass.getResource("/org/openeo/geotrellis/onnx/test_model_float.onnx").toURI).toString

  @BeforeEach
  def setUp(): Unit = {
    OnnxSessionCache.closeIdleSessions()
    OnnxSessionCache.idleTimeoutMillis = 200
  }

  @AfterEach
  def tearDown(): Unit = {
    OnnxSessionCache.idleTimeoutMillis = 30000
    OnnxSessionCache.closeIdleSessions()
  }

  @Test
  def reusesSessionWhileInUseAndClosesAfterIdleTimeout(): Unit = {
    val h1 = OnnxSessionCache.acquire(model)
    val h2 = OnnxSessionCache.acquire(model)
    assertSame(h1.session, h2.session)
    OnnxSessionCache.release(h1)
    Thread.sleep(400)
    assertEquals(1, OnnxSessionCache.size, "session still in use must not be closed")

    OnnxSessionCache.release(h2)
    assertEquals(1, OnnxSessionCache.size)
    Thread.sleep(400)
    assertEquals(0, OnnxSessionCache.size)
  }

  @Test
  def reacquireBeforeTimeoutCancelsClose(): Unit = {
    val s1 = OnnxSessionCache.withSession(model)(identity)
    val h = OnnxSessionCache.acquire(model)
    assertSame(s1, h.session)
    Thread.sleep(400)
    assertEquals(1, OnnxSessionCache.size)
    OnnxSessionCache.release(h)
  }

  @Test
  def doubleReleaseFails(): Unit = {
    val h = OnnxSessionCache.acquire(model)
    OnnxSessionCache.release(h)
    assertThrows(classOf[IllegalStateException], () => OnnxSessionCache.release(h))
  }

  @Test
  def doubleReleaseWhileOtherHolderActiveFailsAndKeepsSessionOpen(): Unit = {
    val h1 = OnnxSessionCache.acquire(model)
    val h2 = OnnxSessionCache.acquire(model)
    OnnxSessionCache.release(h1)
    assertThrows(classOf[IllegalStateException], () => OnnxSessionCache.release(h1))
    Thread.sleep(400)
    assertEquals(1, OnnxSessionCache.size, "session held by h2 must stay open")
    OnnxSessionCache.release(h2)
  }

  /** Runs real inference, which fails with IllegalStateException if the session was closed underneath us. */
  private def runInference(session: OrtSession): Unit = {
    val inputName = session.getInputNames.iterator().next()
    val shape = session.getInputInfo.get(inputName).getInfo.asInstanceOf[TensorInfo].getShape.map(d => if (d < 0) 1L else d)
    val env = OrtEnvironment.getEnvironment()
    Using.Manager { use =>
      val tensor = use(OnnxTensor.createTensor(env, FloatBuffer.allocate(shape.product.toInt), shape))
      use(session.run(java.util.Map.of(inputName, tensor)))
    }.get
  }

  private def runConcurrently(threads: Int, iterations: Int)(work: Int => Unit): Seq[Throwable] = {
    val pool = Executors.newFixedThreadPool(threads)
    val start = new CountDownLatch(1)
    val errors = new ConcurrentLinkedQueue[Throwable]()
    try {
      (0 until threads).foreach { _ =>
        pool.submit(new Runnable {
          override def run(): Unit = {
            start.await()
            (0 until iterations).foreach { i =>
              try work(i) catch { case e: Throwable => errors.add(e) }
            }
          }
        })
      }
      start.countDown()
      pool.shutdown()
      assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS), "concurrent workers did not finish in time")
    } finally pool.shutdownNow()
    errors.asScala.toSeq
  }

  @Test
  def concurrentUsersShareOneSession(): Unit = {
    OnnxSessionCache.idleTimeoutMillis = 10000
    val sessions = ConcurrentHashMap.newKeySet[OrtSession]()
    val errors = runConcurrently(threads = 16, iterations = 50) { _ =>
      OnnxSessionCache.withSession(model) { session =>
        sessions.add(session)
        runInference(session)
      }
    }
    assertEquals(Seq.empty, errors)
    assertEquals(1, sessions.size, "all threads should share a single session")
    assertEquals(1, OnnxSessionCache.size)
    OnnxSessionCache.closeIdleSessions()
    assertEquals(0, OnnxSessionCache.size)
  }

  @Test
  def concurrentUseRacingWithIdleEvictionNeverUsesClosedSession(): Unit = {
    // Very short timeout so scheduled closes constantly race with new acquires.
    OnnxSessionCache.idleTimeoutMillis = 1
    val sessions = ConcurrentHashMap.newKeySet[OrtSession]()
    val errors = runConcurrently(threads = 16, iterations = 100) { _ =>
      OnnxSessionCache.withSession(model) { session =>
        sessions.add(session)
        runInference(session)
      }
      if (ThreadLocalRandom.current().nextBoolean()) Thread.sleep(ThreadLocalRandom.current().nextInt(3))
    }
    assertEquals(Seq.empty, errors)
    assertTrue(sessions.size >= 1)

    val deadline = System.currentTimeMillis() + 5000
    while (OnnxSessionCache.size > 0 && System.currentTimeMillis() < deadline) Thread.sleep(10)
    assertEquals(0, OnnxSessionCache.size, "all sessions should be closed once idle")
  }

  @Test
  def concurrentClosersNeverCloseSessionInUse(): Unit = {
    OnnxSessionCache.idleTimeoutMillis = 10000
    val errors = runConcurrently(threads = 8, iterations = 100) { i =>
      // Half of the work is aggressive explicit eviction, the other half is real usage.
      if (i % 2 == 0) OnnxSessionCache.closeIdleSessions()
      else OnnxSessionCache.withSession(model)(runInference)
    }
    assertEquals(Seq.empty, errors)
  }
}
