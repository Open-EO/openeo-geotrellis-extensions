package org.openeo.geotrellis

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import geotrellis.util.RangeReader
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertFalse, assertThrows, assertTrue}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import scalaj.http.HttpStatusException

import java.net.{InetSocketAddress, URI}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

class PlanetaryComputerRangeReaderProviderTest {
  private val mpcUrl = "https://sentinel2l2a01.blob.core.windows.net/sentinel2-l2/31/U/FS/2025/02/18/B04.tif" +
    "?st=2025-02-18T10%3A00%3A00Z&se=2025-02-18T10%3A45%3A00Z&sp=rl&sv=2024-05-04&sr=c&sig=abc%3D"

  @Test
  def claimsOnlyAzureBlobSasUrls(): Unit = {
    val provider = new PlanetaryComputerRangeReaderProvider
    assertTrue(provider.canProcess(new URI(mpcUrl)))
    assertFalse(provider.canProcess(new URI(mpcUrl.takeWhile(_ != '?'))))
    assertFalse(provider.canProcess(new URI("https://services.terrascope.be/download/file.tif?sig=abc")))
    assertFalse(provider.canProcess(new URI("s3://bucket/file.tif")))
    assertTrue(new CustomizableHttpRangeReaderProvider().canProcess(new URI(mpcUrl.takeWhile(_ != '?'))))
  }

  @Test
  def isPickedByGeoTrellisForSasUrlsOnly(): Unit = {
    assertTrue(RangeReader(new URI(mpcUrl)).isInstanceOf[PlanetaryComputerRangeReader])
    assertTrue(RangeReader(new URI(mpcUrl.takeWhile(_ != '?'))).isInstanceOf[CustomizableHttpRangeReader])
  }

  @Test
  def parsesSasUrls(): Unit = {
    val signer = new PlanetaryComputerSasSigner("http://unused", None)
    assertEquals(Some(("sentinel2l2a01", "sentinel2-l2")), signer.accountAndContainer(mpcUrl))
    assertEquals(None, signer.accountAndContainer("https://sentinel2l2a01.blob.core.windows.net/sentinel2-l2?sig=abc"))
    assertEquals(Some(Instant.parse("2025-02-18T10:45:00Z")), PlanetaryComputerSasSigner.sasExpiry(mpcUrl))

    assertFalse(signer.isExpiring(mpcUrl, now = Instant.parse("2025-02-18T10:30:00Z")))
    assertTrue(signer.isExpiring(mpcUrl, now = Instant.parse("2025-02-18T10:41:00Z")))
    assertTrue(signer.isExpiring(mpcUrl, now = Instant.parse("2025-02-18T11:00:00Z")))
  }

  // A local "storage account" that only accepts sig=fresh, and a token endpoint that hands out that token.
  private val content = Array.tabulate[Byte](4096)(i => (i % 251).toByte)
  private val forbidden = new AtomicInteger()
  private val tokenRequests = new AtomicInteger()
  @volatile private var tokenStatus = 200
  private var server: HttpServer = _

  @BeforeEach
  def startServer(): Unit = {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/container/", (exchange: HttpExchange) => {
      val query = Option(exchange.getRequestURI.getRawQuery).getOrElse("")
      if (!query.split('&').contains("sig=fresh")) {
        forbidden.incrementAndGet()
        respond(exchange, 403, Array.emptyByteArray)
      } else {
        exchange.getResponseHeaders.add("Accept-Ranges", "bytes")
        Option(exchange.getRequestHeaders.getFirst("Range")) match {
          case Some(range) =>
            val Array(start, end) = range.stripPrefix("bytes=").split('-').map(_.toInt)
            respond(exchange, 206, content.slice(start, math.min(end, content.length - 1) + 1))
          case None =>
            exchange.getResponseHeaders.add("Content-Length", content.length.toString)
            exchange.sendResponseHeaders(200, -1)
            exchange.close()
        }
      }
    })
    server.createContext("/token/", (exchange: HttpExchange) => {
      tokenRequests.incrementAndGet()
      val expiry = Instant.now().plus(45, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.SECONDS)
      val body = s"""{"msft:expiry": "$expiry", "token": "se=${expiry.toString.replace(":", "%3A")}&sp=rl&sig=fresh"}"""
      respond(exchange, tokenStatus, body.getBytes(StandardCharsets.UTF_8))
    })
    server.start()
  }

  @AfterEach
  def stopServer(): Unit = server.stop(0)

  private def respond(exchange: HttpExchange, status: Int, body: Array[Byte]): Unit = {
    exchange.sendResponseHeaders(status, if (body.isEmpty) -1 else body.length)
    if (body.nonEmpty) exchange.getResponseBody.write(body)
    exchange.close()
  }

  private def baseUrl = s"http://127.0.0.1:${server.getAddress.getPort}"

  // the local server's host "127.0.0.1" plays the storage account "127" here
  private def signer = new PlanetaryComputerSasSigner(s"$baseUrl/token", None, blobHostSuffix = ".0.0.1")

  private def reader(url: String) = {
    val httpProvider = new CustomizableHttpRangeReaderProvider
    new PlanetaryComputerRangeReader(url, signer, u => httpProvider.rangeReader(new URI(u)))
  }

  // CustomizableHttpRangeReader asks for one byte more than requested (an inclusive Range end), so the tests
  // only compare the requested bytes.
  private def signedUrl(expiry: Instant, sig: String) =
    s"$baseUrl/container/file.tif?se=${expiry.toString.replace(":", "%3A")}&sp=rl&sig=$sig"

  @Test
  def renewsTokenAfter403(): Unit = {
    val rangeReader = reader(signedUrl(Instant.now().plus(30, ChronoUnit.MINUTES), sig = "revoked"))

    assertEquals(content.length.toLong, rangeReader.totalLength)
    assertArrayEquals(content.slice(100, 201), rangeReader.readRange(100, 101).take(101))
    assertEquals(1, forbidden.get())
    assertEquals(1, tokenRequests.get())
  }

  @Test
  def renewsExpiringTokenBeforeReading(): Unit = {
    val rangeReader = reader(signedUrl(Instant.now().minus(1, ChronoUnit.MINUTES), sig = "expired"))

    assertArrayEquals(content.slice(0, 10), rangeReader.readRange(0, 10).take(10))
    assertEquals(0, forbidden.get())
    assertEquals(1, tokenRequests.get())
  }

  @Test
  def keepsOriginalErrorWhenNoTokenCanBeHad(): Unit = {
    tokenStatus = 404
    val rangeReader = reader(signedUrl(Instant.now().plus(30, ChronoUnit.MINUTES), sig = "revoked"))

    val e = assertThrows(classOf[HttpStatusException], () => rangeReader.readRange(0, 10))
    assertEquals(403, e.code)
    assertEquals(1, tokenRequests.get())
  }
}
