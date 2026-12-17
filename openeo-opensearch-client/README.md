# openeo-opensearch-client

Simple opensearch client for openeo, used by `geotrellis-common`, `openeo-geotrellis` and the Python driver (through py4j, shaded into the `geotrellis-extensions` jar).

This module used to live in the separate `Open-EO/openeo-opensearch-client` repository. It is built as part of this repository and uses its `${revision}` version.

The enabled tests only use the small JSON responses in `src/test/resources/org/openeo`:

```bash
mvn -B -q -o -pl openeo-opensearch-client test
```

`HttpCache` (used by the `@Disabled` tests that depended on the CreoDIAS/CDSE APIs) caches live responses in `src/test/resources/org/openeo/httpsCache`, which is deliberately kept empty here. The roughly 12,800 responses (110 MB) recorded in the old `Open-EO/openeo-opensearch-client` repository were not carried over; re-enabled tests download what they need again.
