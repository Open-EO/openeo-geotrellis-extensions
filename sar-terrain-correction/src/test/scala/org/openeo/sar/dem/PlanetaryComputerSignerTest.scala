package org.openeo.sar.dem

import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test

class PlanetaryComputerSignerTest {
  private val DemHref =
    "https://elevationeuwest.blob.core.windows.net/copernicus-dem/COP30_hh/Copernicus_DSM_COG_10_N47_00_E012_00_DEM.tif"

  @Test
  def tokenIsRequestedPerStorageAccountAndContainer(): Unit =
    assertEquals(
      "https://token-cache.example/api/sas/v1/token/elevationeuwest/copernicus-dem",
      PlanetaryComputerSigner.tokenUrl(DemHref, "https://token-cache.example/api/sas/v1/token"))

  @Test
  def hrefThatIsNotABlobUrlIsRejected(): Unit =
    assertThrows(classOf[IllegalArgumentException],
      () => PlanetaryComputerSigner.tokenUrl("https://example.com/dem.tif", "https://pc.example/token"))
}
