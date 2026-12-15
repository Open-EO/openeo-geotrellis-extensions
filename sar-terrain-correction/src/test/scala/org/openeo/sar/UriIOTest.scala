package org.openeo.sar

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.openeo.geotrellis.PlanetaryComputerSasSigner
import org.openeo.sar.io.UriIO
import scalaj.http.HttpStatusException

import java.net.{InetSocketAddress, URI}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

class UriIOTest {
  // A local "storage account" that only accepts sig=fresh, and a token endpoint that hands out that token.
  private val xml = "<product/>"
  private val forbidden = new AtomicInteger()
  private val tokenRequests = new AtomicInteger()
  @volatile private var tokenStatus = 200
  private var server: HttpServer = _

  @BeforeEach
  def startServer(): Unit = {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/container/", (exchange: HttpExchange) => {
      val query = Option(exchange.getRequestURI.getRawQuery).getOrElse("")
      if (query.split('&').contains("sig=fresh")) respond(exchange, 200, xml)
      else {
        forbidden.incrementAndGet()
        respond(exchange, 403, "")
      }
    })
    server.createContext("/token/", (exchange: HttpExchange) => {
      tokenRequests.incrementAndGet()
      val expiry = Instant.now().plus(45, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.SECONDS)
      respond(exchange, tokenStatus,
        s"""{"msft:expiry": "$expiry", "token": "se=${expiry.toString.replace(":", "%3A")}&sp=rl&sig=fresh"}""")
    })
    server.start()
  }

  @AfterEach
  def stopServer(): Unit = server.stop(0)

  private def respond(exchange: HttpExchange, status: Int, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    exchange.sendResponseHeaders(status, if (bytes.isEmpty) -1 else bytes.length)
    if (bytes.nonEmpty) exchange.getResponseBody.write(bytes)
    exchange.close()
  }

  private def baseUrl = s"http://127.0.0.1:${server.getAddress.getPort}"

  // the local server's host "127.0.0.1" plays the storage account "127" here
  private lazy val signer = new PlanetaryComputerSasSigner(s"$baseUrl/token", None, blobHostSuffix = ".0.0.1")

  private def signedUri(expiry: Instant, sig: String) =
    new URI(s"$baseUrl/container/annotation.xml?se=${expiry.toString.replace(":", "%3A")}&sp=rl&sig=$sig")

  private def read(uri: URI): String = {
    val in = UriIO.openInputStream(uri, signer)
    try new String(in.readAllBytes(), StandardCharsets.UTF_8) finally in.close()
  }

  @Test
  def renewsExpiredTokenBeforeReading(): Unit = {
    assertEquals(xml, read(signedUri(Instant.now().minus(1, ChronoUnit.MINUTES), sig = "expired")))
    assertEquals(0, forbidden.get())
    assertEquals(1, tokenRequests.get())
  }

  @Test
  def renewsTokenAfter403(): Unit = {
    assertEquals(xml, read(signedUri(Instant.now().plus(30, ChronoUnit.MINUTES), sig = "revoked")))
    assertEquals(1, forbidden.get())
    assertEquals(1, tokenRequests.get())
  }

  @Test
  def keepsOriginalErrorWhenNoTokenCanBeHad(): Unit = {
    tokenStatus = 404
    val uri = signedUri(Instant.now().plus(30, ChronoUnit.MINUTES), sig = "revoked")

    val e = assertThrows(classOf[HttpStatusException], () => read(uri))
    assertEquals(403, e.code)
  }

  @Test
  def leavesNonAzureUrlsAlone(): Unit = {
    // with the real Blob host suffix, the local server is not a storage account: no renewal, even if expired
    val blobOnly = new PlanetaryComputerSasSigner(s"$baseUrl/token", None)
    val uri = signedUri(Instant.now().minus(1, ChronoUnit.MINUTES), sig = "revoked")

    val e = assertThrows(classOf[HttpStatusException], () => UriIO.openInputStream(uri, blobOnly))
    assertEquals(403, e.code)
    assertEquals(1, forbidden.get())
    assertEquals(0, tokenRequests.get())
  }
}
