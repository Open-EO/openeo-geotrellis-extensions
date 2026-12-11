package org.openeo.geotrellis

import io.circe.Decoder
import io.circe.parser.decode
import org.openeo.logging.JsonLayout
import org.slf4j.{Logger, LoggerFactory}
import scalaj.http.Http

import java.net.{URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.util.Try

/**
 * Renews the SAS token of Microsoft Planetary Computer asset URLs.
 *
 * load_stac signs Planetary Computer asset hrefs once, in the driver (`planetary_computer.sign_inplace`), and the
 * executors read the rasters with those URLs. Planetary Computer SAS tokens are valid for about 45 minutes, so a
 * job that is still reading after that fails with HTTP 403 ("Server failed to authenticate the request"). This
 * signer gives such a URL a fresh token from the same SAS token endpoint the Python SDK uses
 * (`PC_SDK_SAS_URL`, `PC_SDK_SUBSCRIPTION_KEY`).
 *
 * It only touches Azure Blob URLs that already carry a SAS token (a `sig` query parameter); the rest of the URL is
 * kept and only the query string is replaced by the new token, as `planetary_computer.sign` does. Tokens are cached
 * per storage account and container in this JVM. If the token endpoint doesn't know the account (e.g. a SAS URL that
 * did not come from Planetary Computer), it gives up and the caller keeps its original behaviour.
 */
class PlanetaryComputerSasSigner(
  tokenEndpoint: String,
  subscriptionKey: Option[String],
  blobHostSuffix: String = ".blob.core.windows.net",
  refreshMarginSeconds: Long = 300,
  failureBackoffSeconds: Long = 600,
) {
  import PlanetaryComputerSasSigner._

  private val tokens = new ConcurrentHashMap[(String, String), Token]()
  private val failures = new ConcurrentHashMap[(String, String), Instant]()
  private val locks = new ConcurrentHashMap[(String, String), AnyRef]()

  /** Storage account and container of an Azure Blob URL that carries a SAS token. */
  def accountAndContainer(url: String): Option[(String, String)] = Try(new URI(url)).toOption.flatMap { uri =>
    val host = Option(uri.getHost).getOrElse("")
    val path = Option(uri.getPath).getOrElse("").stripPrefix("/")
    val hasSas = queryParameters(uri).contains("sig")
    val container = path.takeWhile(_ != '/')

    if (hasSas && host.endsWith(blobHostSuffix) && container.nonEmpty && path.length > container.length)
      Some((host.stripSuffix(blobHostSuffix), container))
    else None
  }

  /** Whether `url` is a SAS URL whose token expires within the refresh margin. */
  def isExpiring(url: String, now: Instant = Instant.now()): Boolean =
    accountAndContainer(url).isDefined && sasExpiry(url).exists(expiry => !expiry.isAfter(now.plusSeconds(refreshMarginSeconds)))

  /**
   * `url` with a token that is valid beyond the refresh margin, or None if this signer can't provide one
   * (not a SAS URL, or the token endpoint refused). The result can equal `url` if it already carries that token.
   */
  def resign(url: String, now: Instant = Instant.now()): Option[String] =
    accountAndContainer(url).flatMap { case key @ (account, container) =>
      token(key, now).map { token =>
        val uri = new URI(url)
        val resigned = new URI(uri.getScheme, uri.getRawAuthority, uri.getRawPath, null, null).toString + "?" + token.query
        logger.debug(JsonLayout.DEVELOPER, s"load_stac: Renewed SAS token of ${uri.getRawPath} on account=$account, valid until ${token.expiry}")
        resigned
      }
    }

  private def token(key: (String, String), now: Instant): Option[Token] = {
    def cachedToken: Option[Token] = Option(tokens.get(key)).filter(_.expiry.isAfter(now.plusSeconds(refreshMarginSeconds)))
    def recentlyFailed: Boolean = Option(failures.get(key)).exists(_.plusSeconds(failureBackoffSeconds).isAfter(now))

    cachedToken.orElse {
      if (recentlyFailed) None
      else locks.computeIfAbsent(key, _ => new Object).synchronized {
        // one token request per account and container at a time; concurrent readers wait for it
        cachedToken.orElse {
          val fetched = fetchToken(key)
          fetched match {
            case Some(token) =>
              tokens.put(key, token)
              failures.remove(key)
            case None =>
              failures.put(key, now)
          }
          fetched
        }
      }
    }
  }

  private def fetchToken(key: (String, String)): Option[Token] = {
    val (account, container) = key
    val request = subscriptionKey.foldLeft(
      Http(s"${tokenEndpoint.stripSuffix("/")}/$account/$container").timeout(connTimeoutMs = 10000, readTimeoutMs = 40000)
    ) { case (http, subscriptionKey) => http.header("Ocp-Apim-Subscription-Key", subscriptionKey) }

    val result = Try(withRetryAfterRetries(s"load_stac: SAS token for $account/$container")(request.asString)).toEither
      .left.map(_.getMessage)
      .flatMap { response =>
        if (response.isSuccess) decode[TokenResponse](response.body).left.map(_.getMessage)
        else Left(s"HTTP ${response.code}")
      }
      .flatMap { response =>
        Try(Instant.parse(response.expiry)).toEither
          .left.map(_.getMessage)
          .map(expiry => Token(response.token.stripPrefix("?"), expiry))
      }

    result match {
      case Right(token) =>
        logger.info(JsonLayout.DEVELOPER, s"load_stac: Got SAS token for account=$account container=$container, valid until ${token.expiry}")
        Some(token)
      case Left(error) =>
        logger.warn(JsonLayout.DEVELOPER, s"load_stac: Could not get a SAS token for account=$account container=$container from $tokenEndpoint: $error")
        None
    }
  }
}

object PlanetaryComputerSasSigner {
  private implicit val logger: Logger = LoggerFactory.getLogger(classOf[PlanetaryComputerSasSigner])

  private val DefaultTokenEndpoint = "https://planetarycomputer.microsoft.com/api/sas/v1/token"

  /** Configured like the planetary-computer Python SDK, so drivers and executors use the same endpoint. */
  lazy val default: PlanetaryComputerSasSigner = new PlanetaryComputerSasSigner(
    tokenEndpoint = sys.env.get("PC_SDK_SAS_URL").filter(_.nonEmpty).getOrElse(DefaultTokenEndpoint),
    subscriptionKey = sys.env.get("PC_SDK_SUBSCRIPTION_KEY").filter(_.nonEmpty),
  )

  private case class TokenResponse(expiry: String, token: String)

  private implicit val tokenResponseDecoder: Decoder[TokenResponse] =
    Decoder.forProduct2("msft:expiry", "token")(TokenResponse.apply)

  private case class Token(query: String, expiry: Instant)

  /** The expiry (`se`) of a SAS URL. */
  def sasExpiry(url: String): Option[Instant] =
    Try(new URI(url)).toOption
      .flatMap(uri => queryParameters(uri).get("se"))
      .flatMap(se => Try(Instant.parse(se)).toOption)

  private def queryParameters(uri: URI): Map[String, String] =
    Option(uri.getRawQuery).toSeq
      .flatMap(_.split('&'))
      .filter(_.nonEmpty)
      .map { parameter =>
        val (name, value) = parameter.span(_ != '=')
        URLDecoder.decode(name, StandardCharsets.UTF_8) -> URLDecoder.decode(value.drop(1), StandardCharsets.UTF_8)
      }
      .toMap
}
