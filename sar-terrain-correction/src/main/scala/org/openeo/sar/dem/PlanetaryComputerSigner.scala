package org.openeo.sar.dem

import com.fasterxml.jackson.databind.ObjectMapper

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{URI, URL}
import java.time.{Duration, Instant}
import java.util.concurrent.ConcurrentHashMap

/** Signs Microsoft Planetary Computer asset hrefs with a SAS token. Tokens are per storage container and short-lived,
 *  so they are cached until shortly before they expire.
 *
 *  Like the Planetary Computer Python SDK, the token is requested as `<base>/<storage account>/<container>`, with
 *  `<base>` from the environment variable `PC_SDK_SAS_URL` (default: the public endpoint). */
object PlanetaryComputerSigner {
  private val Host = "planetarycomputer.microsoft.com"
  private val DefaultTokenBaseUrl = s"https://$Host/api/sas/v1/token"
  private val RefreshMargin = Duration.ofMinutes(2)
  private val BlobHref = """^https://([a-z0-9]{3,24})\.blob\.core\.windows\.net/([a-z0-9][a-z0-9-]{1,62})/.+""".r

  private final case class Token(value: String, expiry: Instant)

  private val tokens = new ConcurrentHashMap[String, Token]()
  private val mapper = new ObjectMapper
  private lazy val http = HttpClient.newHttpClient()

  def isPlanetaryComputer(endpoint: URL): Boolean = endpoint.getHost.equalsIgnoreCase(Host)

  /** The token endpoint for the storage container that `href` points into. */
  def tokenUrl(href: String, tokenBaseUrl: String = sys.env.getOrElse("PC_SDK_SAS_URL", DefaultTokenBaseUrl)): String =
    href match {
      case BlobHref(account, container) => s"$tokenBaseUrl/$account/$container"
      case _ => throw new IllegalArgumentException(s"sar_backscatter: cannot sign '${href.takeWhile(_ != '?')}': " +
        "expected https://<storage account>.blob.core.windows.net/<container>/<blob>")
    }

  def sign(href: String): String = {
    val url = tokenUrl(href)
    val token = tokens.compute(url, (_, cached) =>
      if (cached != null && Instant.now().plus(RefreshMargin).isBefore(cached.expiry)) cached else fetch(url)).value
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
