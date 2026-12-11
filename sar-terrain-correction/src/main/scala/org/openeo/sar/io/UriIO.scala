package org.openeo.sar.io

import geotrellis.store.s3.AmazonS3URI
import org.openeo.geotrellis.creo.CreoS3Utils
import org.openeo.geotrellis.{PlanetaryComputerSasSigner, withRetryAfterRetries}
import org.slf4j.{Logger, LoggerFactory}
import scalaj.http.Http

import java.io.{BufferedInputStream, ByteArrayInputStream, FileNotFoundException, InputStream}
import java.net.URI
import scala.xml.{Elem, XML}

/** Uniform reader for SAR auxiliary files. Dispatches on the URI scheme:
 *
 *  - `s3://bucket/key`            -> [[CreoS3Utils.readFromS3]] (proxy-aware, CDSE-aware)
 *  - `http://` / `https://`       -> `scalaj-http`, retried via [[withRetryAfterRetries]]; Azure Blob SAS URLs get
 *                                    a new token from [[PlanetaryComputerSasSigner]] when theirs has expired
 *  - `file://` / no scheme        -> local file
 *
 *  The S3 path bypasses the JDK's lack of an `s3` URLStreamHandler and reuses
 *  the credentials/endpoint logic that the rest of the openeo-geotrellis
 *  stack already uses for CDSE / CloudFerro / WAW. */
object UriIO {

  private implicit val logger: Logger = LoggerFactory.getLogger(UriIO.getClass)

  /** Open an `InputStream` for the given URI. Caller is responsible for closing. */
  def openInputStream(uri: URI,
                      signer: PlanetaryComputerSasSigner = PlanetaryComputerSasSigner.default): InputStream = {
    logger.debug(s"sar_backscatter: opening URI $uri")
    uri.getScheme match {

      case "s3" =>
        val in = CreoS3Utils.readFromS3(new AmazonS3URI(uri))
        if (in == null) throw new FileNotFoundException(s"sar_backscatter: S3 object not found: $uri")
        new BufferedInputStream(in)

      case "http" | "https" =>
        val url = uri.toString
        val bytes =
          if (signer.accountAndContainer(url).isDefined) fetchWithRenewal(url, signer) // Azure Blob SAS URL
          else get(url).throwError.body
        new BufferedInputStream(new ByteArrayInputStream(bytes))

      case "file" =>
        new BufferedInputStream(uri.toURL.openStream())

      case null =>
        new BufferedInputStream(new java.io.FileInputStream(uri.getPath))

      case other =>
        throw new IllegalArgumentException(s"sar_backscatter: unsupported URI scheme: $other ($uri)")
    }
  }

  // withRetryAfterRetries retries 5xx, socket errors and rate limiting responses (429/498, honoring Retry-After)
  // with backoff.
  private def get(url: String) = withRetryAfterRetries(s"sar_backscatter - fetching ${url.takeWhile(_ != '?')}") {
    Http(url).asBytes
  }

  /** Like `PlanetaryComputerRangeReader`: renew a token that is about to expire, and once more after a 403. */
  private def fetchWithRenewal(url: String, signer: PlanetaryComputerSasSigner): Array[Byte] = {
    val current = if (signer.isExpiring(url)) signer.resign(url).getOrElse(url) else url
    val response = get(current)
    val resigned = if (response.code == 403) signer.resign(url).filter(_ != current) else None
    resigned.map { renewed =>
      logger.info(s"sar_backscatter: retrying ${new URI(url).getRawPath} with a renewed SAS token after HTTP 403")
      get(renewed)
    }.getOrElse(response).throwError.body
  }

  /** Read the URI fully into memory and parse it as XML. */
  def loadXml(uri: URI): Elem = {
    val in = openInputStream(uri)
    try XML.load(in) finally in.close()
  }
}
