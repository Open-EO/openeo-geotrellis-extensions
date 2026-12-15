package org.openeo.geotrellis

import geotrellis.util.{RangeReader, RangeReaderProvider}
import org.openeo.logging.JsonLayout
import org.slf4j.{Logger, LoggerFactory}
import scalaj.http.HttpStatusException

import java.net.URI

/**
 * Range reader provider for Microsoft Planetary Computer assets: Azure Blob URLs signed with a SAS token.
 *
 * Reading is left to [[CustomizableHttpRangeReaderProvider]]; this provider only keeps the SAS token valid, see
 * [[PlanetaryComputerSasSigner]]. It must be listed before [[CustomizableHttpRangeReaderProvider]] in
 * META-INF/services/geotrellis.util.RangeReaderProvider. Other http(s) URLs are not claimed and are read as before.
 */
class PlanetaryComputerRangeReaderProvider extends RangeReaderProvider {
  private def signer: PlanetaryComputerSasSigner = PlanetaryComputerSasSigner.default

  override def canProcess(uri: URI): Boolean = signer.accountAndContainer(uri.toString).isDefined

  override def rangeReader(uri: URI): RangeReader = {
    val httpRangeReaderProvider = new CustomizableHttpRangeReaderProvider
    new PlanetaryComputerRangeReader(uri.toString, signer, url => httpRangeReaderProvider.rangeReader(new URI(url)))
  }
}

/**
 * Delegates to the reader made by `newReader`. Before a read, it renews a token that is about to expire; after a
 * 403, it renews the token and tries once more. If no new token can be had, it behaves like the delegate.
 */
class PlanetaryComputerRangeReader(url: String, signer: PlanetaryComputerSasSigner, newReader: String => RangeReader)
  extends RangeReader {
  import PlanetaryComputerRangeReader._

  @volatile private var currentUrl: String = url
  @volatile private var delegate: RangeReader = newReader(url)

  override lazy val totalLength: Long = withValidToken(_.totalLength)

  // readClippedRange is protected in RangeReader; readRange only clips to the length again, which is a no-op here
  override protected def readClippedRange(start: Long, length: Int): Array[Byte] =
    withValidToken(_.readRange(start, length))

  private def withValidToken[T](read: RangeReader => T): T = {
    if (signer.isExpiring(currentUrl)) renewToken()

    val reader = delegate
    try read(reader)
    catch {
      case e: HttpStatusException if e.code == 403 && renewToken(failedReader = Some(reader)) =>
        logger.info(JsonLayout.DEVELOPER, s"load_stac: Retrying ${new URI(currentUrl).getRawPath} with a renewed SAS token after HTTP 403: ${e.statusLine}")
        read(delegate)
    }
  }

  /**
   * Whether the delegate now reads with a renewed token. If `failedReader` is no longer the delegate, another
   * thread has renewed the token in the meantime.
   */
  private def renewToken(failedReader: Option[RangeReader] = None): Boolean = synchronized {
    if (failedReader.exists(_ ne delegate)) true
    else signer.resign(currentUrl) match {
      case Some(resigned) if resigned != currentUrl =>
        currentUrl = resigned
        delegate = newReader(resigned)
        true
      case _ => false
    }
  }
}

object PlanetaryComputerRangeReader {
  private val logger: Logger = LoggerFactory.getLogger(classOf[PlanetaryComputerRangeReader])
}
