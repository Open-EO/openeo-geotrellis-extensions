package org.openeo.opensearch

import geotrellis.vector.ProjectedExtent
import org.apache.commons.lang3.StringUtils
import org.openeo.opensearch.OpenSearchResponses.{Feature, FeatureCollection}
import org.openeo.opensearch.backends._
import org.slf4j.LoggerFactory

import java.io.IOException
import java.net.http.HttpResponse.BodyHandlers
import java.net.http.{HttpClient, HttpRequest => JHttpRequest}
import java.net.{URI, URL}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.ZoneOffset.UTC
import java.time.{Duration, LocalDate, OffsetTime, ZonedDateTime}
import java.util
import java.util.concurrent.atomic.AtomicLong
import scala.collection.Map
import scala.jdk.OptionConverters._

/**
 *
 * WARNING: copy to avoid cyclic dependencies.
 * We may need a separate scala opensearch library.
 */
object OpenSearchClient {
  private val logger = LoggerFactory.getLogger(classOf[OpenSearchClient])
  private val requestCounter = new AtomicLong

  private val httpClient: HttpClient = HttpClient.newBuilder()
    .followRedirects(HttpClient.Redirect.NORMAL)
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  def apply(endpoint: URL, isUTM: Boolean = false, clientType: String = "", allowParallelQuery: Boolean = false, oneOrbitPerDay: Boolean = false): OpenSearchClient = {
    if (clientType != "") {
      clientType.toLowerCase() match {
        case "stac" => new STACClient(endpoint, false)
        case "stacs3" => new STACClient(endpoint, true)
        case "creodias" => new CreodiasClient(endpoint)
        case "oscars" => new OscarsClient(endpoint, isUTM)
        case _ => throw new IllegalArgumentException(s"Unknown catalog type: $clientType")
      }
    } else {
      // Guess Catalog Type using URL.
      endpoint.toString match {
        case s if s.contains("creo") => new CreodiasClient(endpoint)
        case s if s.contains("catalogue.dataspace.copernicus.eu/resto") => new CreodiasClient(endpoint, allowParallelQuery, oneOrbitPerDay)
        case s if s.contains("aws") => new STACClient(endpoint)
        case s if s.contains("c-scale") => new STACClient(endpoint, false)
        case _ => new OscarsClient(endpoint, isUTM)
      }
    }
  }


  /**
   *  Create a new OpenSearchClient.
   *
   *  @param endpoint An URL or a glob pattern.
   *  @param isUTM Whether the requested features are in UTM.
   *               This is an issue with some OSCARS catalogs where they don't specify the UTM zone.
   *               If isUTM is true, the UTM crs is guessed from the feature's extent.
   *               This parameter is only used for the OscarsClient.
   *  @param dateRegex A regex to extract the date from a filename.
*                      This parameter is only used for glob based endpoints.
   *  @param bands A list of bands to extract from the files.
   *               This parameter is only used for glob based endpoints.
   *  @param clientType The type of client to use.
   *                    Currently supported:
   *                      Glob based: "cgls", "agera5", "globspatialonly".
   *                      URL based: "stac", "creodias", "oscars".
   *                    This parameter is only used for glob based endpoints.
   *  @return An OpenSearchClient.
   *  @throws IllegalArgumentException if the catalogType is unknown.
   */
  def apply(endpoint: String, isUTM: Boolean, dateRegex: String, bands: util.List[String], clientType: String,
            allowParallelQuery: Boolean, oneOrbitPerDay: Boolean): OpenSearchClient = {
    clientType match {
      case "cgls_oscars" => new CGLSOscarsClient(URI.create(endpoint).toURL, bands)
      case "agera5" => new Agera5SearchClient(endpoint, bands, dateRegex.r.unanchored)
      case "globspatialonly" => new GeotiffNoDateSearchClient(endpoint, bands)
      case _ => apply(URI.create(endpoint).toURL, isUTM, clientType, allowParallelQuery, oneOrbitPerDay)
    }
  }

  def apply(endpoint: String, isUTM: Boolean, dateRegex: String, bands: util.List[String], clientType: String,
            allowParallelQuery: Boolean): OpenSearchClient = {
    apply(endpoint, isUTM, dateRegex, bands, clientType, allowParallelQuery, oneOrbitPerDay = false)
  }

  def apply(endpoint: String, isUTM: Boolean, dateRegex: String, bands: util.List[String], clientType: String): OpenSearchClient = {
    apply(endpoint, isUTM, dateRegex, bands, clientType, allowParallelQuery = false, oneOrbitPerDay = false)
  }

  def apply(endpoint: URL, isUTM: Boolean, clientType: String): OpenSearchClient = {
    apply(endpoint, isUTM, clientType, allowParallelQuery = false)
  }
}

abstract class OpenSearchClient {
  import OpenSearchClient._

  def getProducts(collectionId: String,
                  dateRange : (LocalDate, LocalDate),
                  bbox: ProjectedExtent,
                  attributeValues: Map[String, Any], correlationId: String,
                  processingLevel: String): Seq[Feature] = {

    val (startDate, endDate) = dateRange
    val start = startDate.atStartOfDay(UTC)
    val end = if (startDate isEqual endDate) {
      val endOfDay = OffsetTime.of(23, 59, 59, 999999999, UTC)
      endDate.atTime(endOfDay).toZonedDateTime
    } else {
      endDate.atStartOfDay(UTC)
    }

    getProducts(collectionId, Some((start, end)), bbox, attributeValues, correlationId = correlationId, processingLevel)
  }

  def getProducts(collectionId: String,
                  dateRange: Option[(ZonedDateTime, ZonedDateTime)],
                  bbox: ProjectedExtent,
                  attributeValues: Map[String, Any] = Map(), correlationId: String = "",
                  processingLevel: String = ""): Seq[Feature]

  def getProducts(collectionId: String,
                  dateRange: Option[(ZonedDateTime, ZonedDateTime)],
                  bbox: ProjectedExtent,
                  correlationId: String,
                  processingLevel: String) : Seq[Feature] =
    getProducts(collectionId, dateRange, bbox, Map[String, Any](), correlationId=correlationId, processingLevel)

  protected def getProductsFromPage(collectionId: String,
                            dateRange: Option[(ZonedDateTime, ZonedDateTime)],
                            bbox: ProjectedExtent,
                            attributeValues: Map[String, Any], correlationId: String,
                            processingLevel: String,
                            page: Int): FeatureCollection

  def getCollections(correlationId: String = ""): Seq[Feature]

  protected def http(url: String): HttpRequest = HttpRequest(url)

  protected def clientId(correlationId: String): String = {
    if (correlationId.isEmpty) correlationId
    else {
      val count = requestCounter.getAndIncrement()
      s"${correlationId}_$count"
    }
  }

  protected def execute(request: HttpRequest): String = withRetries {
    val url = request.url

    val httpRequest = JHttpRequest.newBuilder(URI.create(url))
      .timeout(Duration.ofMinutes(5)) // as catalogue API can be really slow
      .GET()
      .build()

    val response = try httpClient.send(httpRequest, BodyHandlers.ofString(UTF_8))
    catch {
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new IOException(s"Interrupted while requesting $url", e)
    }

    val code = response.statusCode()
    logger.info(s"$url returned $code")
    if (code >= 400) {
      val retryAfter =
        if (code == 429) response.headers().firstValue("Retry-After").toScala.flatMap(parseRetryAfter(_))
        else None
      val contentType = response.headers().firstValue("Content-Type").orElse("")

      if (contentType contains "json") {
        io.circe.parser.parse(response.body()) match {
          case Left(failure) => throw new HttpStatusException(code, s"Could not parse $code response to catalog request $url: $failure; body was: ${StringUtils.abbreviate(response.body(), 1000)}", retryAfter, failure)
          case Right(json) => throw new HttpStatusException(code, s"Catalog request $url returned $code response; body was: ${StringUtils.abbreviate(json.noSpaces, 1000)}", retryAfter)
        }
      } else {
        throw new HttpStatusException(code, s"Catalog request $url returned $code response; body was: ${StringUtils.abbreviate(response.body(), 1000)}", retryAfter)
      }
    } else {
      val body = response.body()

      if (body.trim.isEmpty) {
        throw new IOException(s"Catalog request $url returned $code; body was empty")
      }

      body
    }
  }

  def equals(obj: Any): Boolean
  def hashCode(): Int
}
