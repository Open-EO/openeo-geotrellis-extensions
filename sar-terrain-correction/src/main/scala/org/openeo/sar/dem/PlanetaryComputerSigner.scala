package org.openeo.sar.dem

import com.fasterxml.jackson.databind.ObjectMapper

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{URI, URL}
import java.time.{Duration, Instant}
import java.util.concurrent.ConcurrentHashMap

/** Signs Microsoft Planetary Computer asset hrefs with a SAS token. Tokens are per collection and short-lived,
 *  so they are cached until shortly before they expire. */
object PlanetaryComputerSigner {
  private val Host = "planetarycomputer.microsoft.com"
  private val RefreshMargin = Duration.ofMinutes(2)

  private final case class Token(value: String, expiry: Instant)

  private val tokens = new ConcurrentHashMap[String, Token]()
  private val mapper = new ObjectMapper
  private lazy val http = HttpClient.newHttpClient()

  /** The token endpoint for the collection, if the STAC API at `endpoint` is the Planetary Computer's. */
  def tokenUrl(endpoint: URL, collectionId: String): Option[String] =
    if (endpoint.getHost.equalsIgnoreCase(Host)) Some(s"https://$Host/api/sas/v1/token/$collectionId") else None

  def sign(href: String, tokenUrl: String): String = {
    val token = tokens.compute(tokenUrl, (_, cached) =>
      if (cached != null && Instant.now().plus(RefreshMargin).isBefore(cached.expiry)) cached else fetch(tokenUrl)).value
    href + (if (href.contains("?")) "&" else "?") + token
  }

  private def fetch(tokenUrl: String): Token = {
    val response = http.send(HttpRequest.newBuilder(URI.create(tokenUrl)).GET().build(), HttpResponse.BodyHandlers.ofString())
    if (response.statusCode() != 200)
      throw new IllegalStateException(s"sar_backscatter: getting a SAS token from $tokenUrl failed with HTTP ${response.statusCode()}")
    val json = mapper.readTree(response.body())
    Token(json.get("token").asText(), Instant.parse(json.get("msft:expiry").asText()))
  }
}
