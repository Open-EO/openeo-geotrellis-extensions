package org.openeo.geotrellissentinelhub


import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.time.Duration

class AccessTokenCacheTest {

  @Test
  def testAccessTokenAddedManuallyObeysExpiresIn(): Unit = {
    var nowNanos = 0L
    val cache = new AccessTokenCache(() => nowNanos)
    val clientId = "69f3a081-4b54-43bb-a1fa-e89dd1c05b03"
    val clientSecret = "???"

    val initialAccessToken = AuthApi.AuthResponse("4cc3ss_tok3n", expires_in = Duration.ofSeconds(3))

    cache.get(clientId, clientSecret) { (_, _) => initialAccessToken }

    // should still be valid
    assertEquals(initialAccessToken.access_token, cache.get(clientId, clientSecret) { (_, _) =>
      throw new Exception("should have returned the valid access token and not fetch a new one")
    })

    nowNanos += initialAccessToken.expires_in.toNanos

    val newAccessToken = AuthApi.AuthResponse("n3w_4cc3ss_tok3n", expires_in = Duration.ofSeconds(3))

    assertEquals(newAccessToken.access_token, cache.get(clientId, clientSecret) { (_, _) =>
      newAccessToken
    })
  }
}
