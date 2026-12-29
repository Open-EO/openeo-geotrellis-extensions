# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


<!-- start-of-changelog -->

## Unreleased

### Added

- `save_result` Zarr: support Zarr v3 sharding (`sharding_indexed`) with 4096×4096 default spatial shards (clamped to the output size) and configurable `shard_size` and `chunk_size` per dimension to avoid producing many small chunk files ([#858](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/858)).
- `reduce_spatial`: support CSV/Parquet output format options (`file` and `distributed` filesystems) and in-memory DataFrame results ([#1011](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/1011)).
- Python-Jep UDFs in `apply_neighborhood` can run per temporal window (e.g. `P1M`), optionally with a temporal overlap (Open-EO/openeo-geopyspark-driver#1977).
- `load_stac` from Microsoft Planetary Computer: reads renew the SAS token of the asset URLs when it is about to expire, or after an HTTP 403, instead of failing once the token (valid for about 45 minutes) expires. Jobs that read for longer than that, e.g. large areas or busy clusters, failed with `403 Server failed to authenticate the request`. The new `PlanetaryComputerRangeReaderProvider` only claims Azure Blob URLs with a SAS token and wraps `CustomizableHttpRangeReader`; tokens come from `PC_SDK_SAS_URL` (default `https://planetarycomputer.microsoft.com/api/sas/v1/token`), like the planetary-computer Python SDK.
- `ZarrWriter`: support writing a single Zarr v3 sharded store shard by shard (`saveZarrShard`/`saveZarrShardSpatial`, `finalizeZarr`, `ShardPlanner.planShards`, `DataCubeParameters.setFixedLayout`) for per-shard Spark job execution (Open-EO/openeo-geopyspark-driver#2009, Open-EO/openeo-geopyspark-driver#1842).


### Changed

- Raster reprojection skips per-row polygon intersections for fully covered tiles and avoids computing the target cell size for point sampling.
- `load_collection` and `load_stac` keep input-product provenance out of raster-source shuffle records, reducing metadata memory and shuffle sizes for large multi-band jobs.
- `load_collection`: bound spatial-only partition sizes by temporal depth to avoid out-of-memory failures and extra driver collection when partitioning for temporal processing ([#1081](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/1081)).
- save_result zarr: `ZarrWriter` now writes Zarr v3 instead of v2 ([#932](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/932)):
  - one `zarr.json` per node instead of `.zgroup`/`.zarray`/`.zattrs`; consolidated metadata is inlined in the root `zarr.json` instead of `.zmetadata`.
  - dimensions are stored as `dimension_names` instead of the `_ARRAY_DIMENSIONS` attribute.
  - chunks are stored at `c/[t/]row/col`, little-endian, zstd (level 3) compressed.
  - dropped the `jzarr` dependency; the store is now written with `dev.zarr:zarr-java`.
  - chunks that only contain the fill value are not written.
  - data arrays carry a `_FillValue` attribute when the cell type defines no-data.

- Speed up NetCDF collection reads and exports by reading one timestamp at a time and batching small Spark partitions. Reduce tile copies and driver memory use when writing Zarr and relabeling time ([Open-EO/openeo-geopyspark-driver#2146](https://github.com/Open-EO/openeo-geopyspark-driver/issues/2146)).

### Fixed

- NetCDF export: normalize band names containing spaces, slashes, or other characters unsupported in NetCDF variable names (such as MODIS band labels like `250m 16 days EVI` or `VH/VV`) and deduplicate collisions instead of failing with a `NullPointerException` ([#1062](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/1062), [#323](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/323)).


## 2026-12-07

### Changed

- `sar_backscatter`: computed bands are declared on `schema-product-*` annotation XML links; the standard `mask` band now exposes validity (`1` valid, `0` invalid, NaN outside the swath), while shadow/layover classification remains separate. Sentinel-1 GRD sources expose a fixed band order (`VV, VH, HH, HV, mask, contributing_area, local_incidence_angle, ellipsoid_incidence_angle, ...`), so scenes with different polarisations line up; bands a scene lacks read as NaN. Missing computed-band placeholders retain their correct floating-point cell type ([#869](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/869)).
- `merge_cubes` of a spacetime and a spatial cube now uses a single full outer join with a partitioner that also covers right-only keys, instead of a left join followed by a key lookup (`withRightOnlyTiles`) that triggered an extra Spark job.
- The `openeo-opensearch-client` library (formerly the separate [Open-EO/openeo-opensearch-client](https://github.com/Open-EO/openeo-opensearch-client) repository, moved from its `master` at `b34bfff6`) is now the `openeo-opensearch-client` module of this repository and shares its version (`${revision}`). Packages (`org.openeo.opensearch.*`) and the artifactId (`openeo-opensearch-client_2.13`) are unchanged, and it is still shaded into `geotrellis-extensions`. Changes to the client and to its users can now go into a single PR, and the client is built with this repository's Scala, GeoTrellis and AWS SDK versions.
- `atmospheric_correction` on Sentinel-2 prefers per-pixel angle bands and falls back to tile means when needed. Legacy angle names and explicit overrides still work ([#965](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/965)).
- Sentinel-2 angle bands: the per-pixel bands `granule_metadata##4` to `##7` are named `sunAzimuthAngles`, `sunZenithAngles`, `viewAzimuthAngles` and `viewZenithAngles`, and the tile-mean sun bands `##0` and `##1` are renamed to `sunAzimuthMean` and `sunZenithMean`, following the openEO federation naming convention. The values behind each index are unchanged, so selecting `sunAzimuthAngles` or `sunZenithAngles` now returns per-pixel values instead of tile means. The `SAA`, `SZA`, `VAA` and `VZA` aliases, and the `approximateViewAzimuth`/`approximateViewZenith` collective terms, now resolve to the accurate bands; the mean bands have no aliases. See [docs/sentinel2-angle-bands.md](docs/sentinel2-angle-bands.md) ([#916](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/916)).


### Fixed

- `openeo-logging`: `log4j-layout-template-json` and `log4j-core` are pinned to 2.24.3 (the log4j version shipped by Spark 4.0.x) again. The 2.25.4 layout introduced in #978 failed on Spark's log4j-core 2.24.3 with `NoClassDefFoundError: org/apache/logging/log4j/core/util/internal/instant/InstantFormatter`, so JSON logging was not initialised on YARN ([#1004](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/1004)).
- `ComputeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube` and `compute_generic_timeseries_from_spatial_datacube`: added overloads taking a `SparkAggregateScriptBuilder` together with `output_path`, `output_format` and `output_filesystem`. The Python driver's `aggregate_spatial` always passes a process-graph builder, so the parquet/distributed options were unreachable without them ([#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)).
- ONNX inference (`predict_onnx`): sessions are no longer leaked. They are now release when not used after a default timeout of 30x.

### Added

- Log `audience` (`user`/`developer`) is now derived from the marker in the JSON log layouts: all levels (including `debug`/`trace`) are `user` by default, `JsonLayout.DEVELOPER` marks developer-only statements ([#872](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/872)).
- `ComputeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube` (WKT geometries variant) now also accepts `AggregateOutputOptions` (csv/parquet, file/distributed), and there is an in-memory `compute_generic_timeseries_dataframe_from_datacube` variant for WKT geometries returning a DataFrame. Existing signatures are unchanged ([#970](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/970), part of [#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)).
- `ComputeStatsGeotrellisAdapter.compute_generic_timeseries_from_spatial_datacube` (time-less `aggregate_spatial`) now also accepts `AggregateOutputOptions` (csv/parquet, file/distributed), and there is an in-memory `compute_generic_timeseries_dataframe_from_spatial_datacube` variant returning a DataFrame. Existing signatures are unchanged ([#969](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/969), part of [#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)).
- `sar_backscatter`: `coefficient="gamma0-terrain"` (radiometric terrain correction) is now available for Sentinel-1 GRD. By default the algorithm is `auto` (`options={"rtc_algorithm": "auto"}`): it uses the fast angle-based correction on flat terrain and switches to the more accurate area-based correction (`bilinear_distribution`) only for tiles or neighbourhoods with steep slopes. Use `rtc_algorithm="angle"` or `"bilinear_distribution"` to force one method. See [sar-terrain-correction/README.md](sar-terrain-correction/README.md) ([#869](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/869)).


## Before 2026-11-23

### Added

- aggregate_spatial: `AggregateOutputOptions` (output path, `csv`/`parquet` format, `file`/`distributed` filesystem) and matching `ComputeStatsGeotrellisAdapter.compute_generic_timeseries_from_datacube` overloads. Existing signatures are unchanged and keep writing CSV to a local path ([#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)).
- aggregate_spatial: `ComputeStatsGeotrellisAdapter.compute_generic_timeseries_dataframe_from_datacube` returns the aggregated result as a local DataFrame (no output files) for small timeseries ([#671](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/671)).

### Changed

- Upgrade GeoTrellis to 3.8.1+47-304ec619-SNAPSHOT, including the fix for truncated Deflate streams on incompressible GeoTIFF tiles ([#976](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/976)).
- merge_cubes: the `overlap_resolver` is now evaluated with `OpenEOProcessScriptBuilder` instead of a separate operator mapping, so it behaves exactly like the same process in other callbacks (nodata handling, data types). Notable behaviour changes:
  - `sum` now ignores nodata (default `ignore_nodata=true`): if only one cube has a value, that value is returned instead of nodata. `add` still returns nodata if either input is nodata.
  - `divide` and `mean` now always result in floats (`float32`), also for integer inputs.
- save_result: the GTiff, NetCDF, Zarr and PNG writers return STAC 1.1 items (`Item.toStacMap`/`toJson`) with geometry, bbox in EPSG:4326, `start_datetime`/`end_datetime` and asset media types. `Asset.path` is renamed to `href`, `Asset.bandIndices` is removed and `Item` requires a `crs`. `ZarrWriter.saveZarr*` returns an `Item` (asset key `openEO`). For results without dates, the driver passes the temporal extent with `setTemporalExtent(start, end)` on the output options; without a complete extent `properties.datetime` is `null` and a warning is logged.

### Fixed

- `RasterTileLoader`: no longer fails with `chunk at GridBounds(...) exceeds tile boundary` when a raster source returns the full padded window instead of a clipped raster; an inconsistent raster now fails with a descriptive error.
- Zarr output: the `x`/`y` coordinates, `proj:bbox`, `proj:shape` and array shape now describe the written data, instead of the requested bbox. Coordinates are stored as float64 and the `time` axis is sorted ([#938](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/938)).
- `sum` of boolean values (e.g. as reducer of `aggregate_temporal_period` on `cube > threshold`) now returns the count of `true` values, instead of the xor ([Open-EO/openeo-geopyspark-driver#1923](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1923)).
- JEP UDFs: memory is limited to `spark.executor.pyspark.memory` again, with a soft limit instead of `RLIMIT_AS`, which limited the whole executor JVM. Python and numpy allocations are tracked with `tracemalloc`. When their total exceeds the limit, the running UDFs fail with `UdfMemoryLimitExceeded` (a `MemoryError`) ([#389](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/389)).

### Removed

- `org.openeo.geotrellis.geotiff.PyramidFactory` (`from_disk`, `from_s3`, `from_uris`) and `MultibandCompositeRasterSource`: no longer used by the Python driver ([Open-EO/openeo-geopyspark-driver#1885](https://github.com/Open-EO/openeo-geopyspark-driver/pull/1885)).
- `AgEra5FileLayerProvider`: unused; AgERA5 is loaded through `FileLayerProvider` with `Agera5SearchClient`.
- `MultibandCompositeRasterSource` was merged back into `BandCompositeRasterSource`, which now also preserves all its settings (attributes, predefined extent, `readFullTile`, ...) across `resample`/`convert`/`reproject`.
- Remove `DerivedFromDocumentWriter` ([Open-EO/openeo-geopyspark-driver#1490](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1490))

### Fixed

- load_collection with a masking cube (mask pushdown) and `retainNoDataTiles`: fully masked tiles are now retained as nodata tiles instead of being dropped, so e.g. `aggregate_temporal_period` no longer skips periods where all observations are masked ([#841](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/841)).
- GeoTIFF: `deflate` compression combined with a predictor (2 or 3) no longer fails with `IndexOutOfBoundsException` ([#837](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/837)).
- Loading metrics now consistently count fractional megapixels (1,000,000 band-pixels), with overflow-safe, thread-safe pixel counts and monotonic timing. The loading-speed gauge still reports the latest completed partition's speed per collection.
- merge_cubes: no longer fails on tiles without bands (e.g. `EmptyMultibandTile`).
- Support `is_valid` inside raster callbacks, including `reduce_dimension` callbacks ([#901](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/901)).
- Support `not`, `all` and `xor` on scalar booleans in callbacks (e.g. `filter_labels` with `all([not(date_between(...)), ...])`) ([#286](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/286)).
- merge_cubes: merging a cube with a temporal dimension with a cube without a temporal dimension well now correctly add nodata bands to honor the expected band count.
- Raw integral rasters without a NODATA value no longer treat 0 as NODATA; instead, their cell type is widened (e.g. uint16 to int32) to make room for a NODATA value outside of their original range.
  Do not assume a raw data type if `nodata` is absent in STAC. ([#805](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/805))
- Export cubes of bit cell type to GeoTIFF and netCDF as unsigned bytes with NODATA 255; this information
  is available for exposure in the STAC metadata. ([#863](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/863))
- GeoTIFF/NetCDF save_result: reduce task count ([#366](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/366)).
- `load_collection` for sparse spatial filters: the computed index reduction no longer counts the number of temporal steps twice,
  which resulted in far too small partitions for sparse cubes with many dates. ([#924](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/924))
- Fix `tile_grid` option for GeoTIFF output of spatial data cube ([Open-EO/openeo-geopyspark-driver#1765](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1765))
- Fix job failure upon handling soft error: `java.lang.IllegalArgumentException: Counter SoftErrorMegaPixels is not registered.` ([#946](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/946))

- Sentinel-2 angle bands: missing, malformed or unreadable `MTD_TL.xml` metadata and detector masks now follow the soft-error policy for both tile-mean and per-pixel bands, preserving healthy selected assets and using float32/NaN NoData. Strict reads still fail, cancellation still propagates, and extent-based composite reads preserve healthy bands ([#916](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/916)).

- Sentinel-2 angle-only requests with absent or failed metadata now use float32/NaN placeholders and fall back to the target layout when no feature grid exists; those placeholders follow the normal all-NoData tile policy ([#916](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/916)).

- Sentinel-2 per-pixel angles: GeoTIFF/JP2 imagery shares the angle bands' feature grid, temporary read buffers are bounded to 256 × 256 target pixels, and parsed tile metadata is cached per XML path ([#916](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/916)).

## Before 2026-09-30

- Fixed potential bug in merge of spacetime to spatial data cube, which could have effect when Spark does partial stage recomputes.

### Added

- Support OpenTelemetry Prometheus exporter for metrics scraping ([#717](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/717), [#750](https://github.com/Open-EO/openeo-geotrellis-extensions/pull/750))
- `merge_cubes`: add `mean` as a supported overlap resolver ([#741](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/741))
- Support `mod` process ([#698](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/698))
- Add support for reading ZStd compressed GTiff files ([#516](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/516))
- `saveRDDTemporalAllowAssetPerBand`: add support for overviews ([openeo-geopyspark-driver#1151](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1151))
- Collect and expose input features as STAC item collection files with `derived_from` links ([openeo-geopyspark-driver#1278](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1278))
- Experimental support for CORSA compression and decompression ([#563](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/563), [#577](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/577))
- Experimental support for ONNX models
- Experimental support for improved CORSA compression and decompression ([#702](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/702))
- Support BigTiff output ([#792](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/792))
- Support treating missing angle bands file as soft error ([#692](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/692))
- Fail fast when produced GeoTiff is corrupt ([#794](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/794))
- Avoid GDAL warning: `TIFFReadDirectory:Sum of Photometric type-related color channels and ExtraSamples doesn't match SamplesPerPixel. Defining non-color channels as ExtraSamples.` ([#757](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/757))
- Support `reduce_spatial` ([#791](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/791))

### Changed

- Upgrade Geotrellis library to 3.8.0+9-dbaac792-SNAPSHOT. This may impact code using kernels (e.g. in SCL dilation masks) in a positive way (more accurate).
  Cfr. Geotrellis [changelog](https://github.com/locationtech/geotrellis/blob/master/CHANGELOG.md)
- aggregate_temporal: performance improvement for 2 cases. This tries to avoid empty or small partitions,
  which also results in increased partition sizes, thus has a memory impact. ([#445](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/445))
- `resample_cube_spatial`: for major resolution increase, rearrange datacube. ([#523](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/523))
- `load_collection`/`load_stac`: reduce datacube chunck size for small extents ([#523](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/523))
- Upgrade Spark to 4.0.1
- Upgrade CatBoost to 1.2.10 (Spark 4.0 compatible)
- Upgrade scala to 2.13
- `save_result` : add metadata for NetCDF assets ([#406](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/406))
- `regrid`/`apply_neighborhood`: optimize target partitioner based on target tile size, reducing executor memory pressure for large tiles ([#626](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/626))
- Improve default values for `DataCubeParameters` ([#748](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/748))
- use dataType and nodata from STAC metadata and take a union of the dataTypes for the datacube ([#658](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/658))

### Removed

### Fixed

- `IndexedRasterSource`: fix incorrect `bandCount` (was returning total bands; now correctly returns 1) ([#751](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/751))
- `ValueOffsetRasterSource`: convert `CellType` when needed before applying scale and offset to prevent type mismatch errors ([#754](https://github.com/Open-EO/openeo-geotrellis-extensions/pull/754))
- `GeoTiffReprojectRasterSource`: use accurate reprojection to avoid spatial drift ([#732](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/732))
- Fix extremely slow overlapping polygon split ([#729](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/729))
- Key filtering: do not drop band metadata when filtering datacube keys
- `ValueOffsetRasterSource`: improve integer-underflow warning to include process name, source, cell type and offset ([#740](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/740))
- Remove redundant `Files.exists()` calls that caused unnecessary filesystem overhead
- `load_collection`/`load_stac`: replace `List` with `Seq` to avoid stack overflow on large collections ([#312](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/312))
- Fix thresholds in `linear_scale_range` to trigger type casting ([openeo-geopyspark-driver#1275](https://github.com/Open-EO/openeo-geopyspark-driver/issues/1275))
- Major performance improvement for load_collection/load_stac of (very) sparse datacubes   ([#465](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/465))
- load_collection/load_stac: reduce number of tasks and thus resource use by making partitioner settings adaptive
- `load_stac`: avoid areas of zeroes for assets with integral values that don't define NODATA ([#446](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/446))
- `load_stac`: avoid empty data cube for items with large footprints ([#582](https://github.com/Open-EO/openeo-geotrellis-extensions/issues/582))
- Fix "ripple effect" on download of binary/mask images by converting `BitCellType` to `UByteCellType` in GeoTIFF writer
