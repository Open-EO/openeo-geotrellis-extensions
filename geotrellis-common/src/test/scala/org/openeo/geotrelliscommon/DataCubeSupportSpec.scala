package org.openeo.geotrelliscommon

import geotrellis.layer.{FloatingLayoutScheme, KeyBounds, LayoutDefinition, SpaceTimeKey, SpatialKey, TileLayerMetadata}
import geotrellis.proj4.{CRS, LatLng}
import geotrellis.raster.{CellSize, FloatConstantNoDataCellType, TileLayout, UByteConstantNoDataCellType}
import geotrellis.vector.{Extent, MultiPolygon, ProjectedExtent}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.{Disabled, Test}

import java.time.{LocalDate, ZoneId, ZonedDateTime}
import scala.util.Random

class DataCubeSupportSpec {

  @Disabled
  @Test def testLayerMetadata(): Unit = {

    val box = ProjectedExtent(Extent(660280.2335363723, 4830543.527054116, 660807.1934326619, 4830999.507525481),CRS.fromEpsgCode(32630))
    val globalBounds = ProjectedExtent(Extent(-1.0135500738874659, 43.61065306598471, -1.007392304507547, 43.61453493423263),LatLng)
    print(box.reproject(LatLng))
    val start = LocalDate.parse("2020-04-02").atStartOfDay(ZoneId.systemDefault())
    val end = LocalDate.parse("2020-04-20").atStartOfDay(ZoneId.systemDefault())
    val meta = DatacubeSupport.layerMetadata(box,start,end,10,FloatConstantNoDataCellType,FloatingLayoutScheme(256), CellSize(10, 10),Some(globalBounds))
    print(meta)
    val min = meta.bounds.get.minKey
    assert(min.col >= 0)
    assert(min.row >= 0)

  }

  @Test def testLayerMetadataBending(): Unit = {

    val box = ProjectedExtent(Extent(474275.94784671185, 5652716.683271102, 551324.9238115384, 5671345.942297149),CRS.fromEpsgCode(32631))
    val globalBounds = ProjectedExtent(Extent(2.6326987228571985, 51.02546427180431, 3.734467367171235, 51.19122012259554),LatLng)
    print(box.reproject(LatLng))
    val start = LocalDate.parse("2020-04-02").atStartOfDay(ZoneId.systemDefault())
    val end = LocalDate.parse("2020-04-20").atStartOfDay(ZoneId.systemDefault())
    val meta = DatacubeSupport.layerMetadata(box,start,end,10,FloatConstantNoDataCellType,FloatingLayoutScheme(256), CellSize(10, 10),Some(globalBounds))
    print(meta)
    val min = meta.bounds.get.minKey
    assert(min.col >= 0)
    assert(min.row >= 0)

  }

  @Test
  def optimizeChunkSize():Unit ={
    val metadata = TileLayerMetadata(UByteConstantNoDataCellType,LayoutDefinition(Extent(646660.0, 5678790.0, 649220.0, 5681350.0),TileLayout(1,1,256,256)),Extent(646668.7622376741, 5681108.99671377, 646917.3273239338, 5681335.60711388),CRS.fromEpsgCode(32631),KeyBounds(SpaceTimeKey(0,0,1588809600000L),SpaceTimeKey(0,0,1588809600000L)))
    val parameters = new DataCubeParameters
    parameters.setLayoutScheme("FloatingLayoutScheme")
    val newMetadata = DatacubeSupport.optimizeChunkSize(metadata, Array(MultiPolygon()), Some(parameters), 1).get
    print(newMetadata)
    assertEquals(128,newMetadata.tileCols)
    assertEquals(0,newMetadata.bounds.get.maxKey.col)
    assertEquals(0,newMetadata.bounds.get.maxKey.row)
    assertEquals(0,newMetadata.bounds.get.minKey.row)
    assertEquals(0,newMetadata.bounds.get.minKey.col)

  }

  @Test
  def optimizeChunkSizeNotBelow128():Unit ={
    val metadata512 = TileLayerMetadata(UByteConstantNoDataCellType,LayoutDefinition(Extent(646660.0, 5676230.0, 651780.0, 5681350.0),TileLayout(1,1,512,512)),Extent(646668.7622376741, 5681108.99671377, 646917.3273239338, 5681335.60711388),CRS.fromEpsgCode(32631),KeyBounds(SpaceTimeKey(0,0,1588809600000L),SpaceTimeKey(0,0,1588809600000L)))
    val parameters = new DataCubeParameters
    parameters.setLayoutScheme("FloatingLayoutScheme")
    val metadata256 = DatacubeSupport.optimizeChunkSize(metadata512, Array(MultiPolygon()), Some(parameters), 1).get
    assertEquals(256,metadata256.tileCols)
    val metadata128 = DatacubeSupport.optimizeChunkSize(metadata256, Array(MultiPolygon()), Some(parameters), 1).get
    assertEquals(128,metadata128.tileCols)
    assertEquals(0,metadata128.bounds.get.maxKey.col)
    assertEquals(0,metadata128.bounds.get.maxKey.row)
    assertEquals(0,metadata128.bounds.get.minKey.row)
    assertEquals(0,metadata128.bounds.get.minKey.col)
    // smaller tiles change the content of the result (pixels outside the geometry, fully masked dates)
    assertTrue(DatacubeSupport.optimizeChunkSize(metadata128, Array(MultiPolygon()), Some(parameters), 1).isEmpty)
  }

  @Test
  def optimizeChunkSizeKeepsTilesLargerThanPixelBuffer():Unit ={
    val metadata512 = TileLayerMetadata(UByteConstantNoDataCellType,LayoutDefinition(Extent(646660.0, 5676230.0, 651780.0, 5681350.0),TileLayout(1,1,512,512)),Extent(646668.7622376741, 5681108.99671377, 646917.3273239338, 5681335.60711388),CRS.fromEpsgCode(32631),KeyBounds(SpaceTimeKey(0,0,1588809600000L),SpaceTimeKey(0,0,1588809600000L)))
    val parameters = new DataCubeParameters
    parameters.setLayoutScheme("FloatingLayoutScheme")
    // e.g. apply_kernel with a 301x301 kernel
    parameters.setPixelBuffer(150.5, 150.5)
    val metadata256 = DatacubeSupport.optimizeChunkSize(metadata512, Array(MultiPolygon()), Some(parameters), 1).get
    assertEquals(256,metadata256.tileCols)
    assertTrue(DatacubeSupport.optimizeChunkSize(metadata256, Array(MultiPolygon()), Some(parameters), 1).isEmpty)
  }


  @Test
  def optimizeReduction(): Unit = {

    var startDate: ZonedDateTime = LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.systemDefault())

    val dates: Seq[ZonedDateTime] = for {
      i <- 0 to 30
    } yield startDate.plusDays(i * 10)


    val bounds = new KeyBounds[SpatialKey](
      SpatialKey(0, 0),
      SpatialKey(403, 751)
    )
    val randomKeys: Seq[SpatialKey] = (1 to 4000).map { _ =>
      val col = Random.nextFloat() * bounds.maxKey.col
      val row = Random.nextFloat() * bounds.maxKey.row
      SpatialKey(col.toInt, row.toInt)
    }.distinct

    val cartesian: Seq[SpaceTimeKey] = dates.flatMap(date => randomKeys.map(k => SpaceTimeKey(k.col, k.row, date)))

    val nrBands = 2
    val tileSize = 128
    val cellTypeBits = 32
    val maxPartitionSizeInMb = 10

    var (indexReduction: Int, indices: Array[BigInt]) = DatacubeSupport.optimalReductionForSparseKeys(cartesian, maxPartitionSizeInMb, tileSize, cellTypeBits, nrBands)

    assertEquals(20, indexReduction)
    assertTrue(indices.length > 100 && indices.length < 200, s"partitions: ${indices.length}")
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i-1))
    }

  }


  @Test
  def optimizeReductionWithDenseArea(): Unit = {

    var startDate: ZonedDateTime = LocalDate.parse("2020-01-02").atStartOfDay(ZoneId.systemDefault())

    val dates: Seq[ZonedDateTime] = for {
      i <- 0 to 30
    } yield startDate.plusDays(i * 10)


    val bounds = new KeyBounds[SpatialKey](
      SpatialKey(0, 0),
      SpatialKey(403, 751)
    )
    // fixed seed: some random key distributions yield reduction 19 with only 288 partitions
    val random = new Random(42)
    val randomKeys: Seq[SpatialKey] = (1 to 4000).map { _ =>
      val col = random.nextFloat() * bounds.maxKey.col
      val row = random.nextFloat() * bounds.maxKey.row
      SpatialKey(col.toInt, row.toInt)
    }.distinct

    // mix in an area with dense keys
    val denseKeys:Seq[SpatialKey] =
      for {
        i <- 10 to 20
        j <- 301 to 320
      } yield SpatialKey(i,j)

    val cartesian: Seq[SpaceTimeKey] = dates.flatMap(date => (randomKeys ++ denseKeys).distinct.map(k => SpaceTimeKey(k.col, k.row, date)))

    val nrBands = 2
    val tileSize = 128
    val cellTypeBits = 32
    val maxPartitionSizeInMb = 10

    var (indexReduction: Int, indices: Array[BigInt]) = DatacubeSupport.optimalReductionForSparseKeys(cartesian, maxPartitionSizeInMb, tileSize, cellTypeBits, nrBands)

    assertTrue(indexReduction >= 17 && indexReduction <= 19, s"reduction: $indexReduction")
    assertTrue(indices.length >= 400, s"partitions: ${indices.length}")
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i-1))
    }

  }

  @Test
  def optimizeReductionSentinel2ParcelsBelgium(): Unit = {
    val crs = CRS.fromEpsgCode(32631)
    val layout = LayoutDefinition(Extent(467580.0, 5613200.0, 699260.0, 5707920.0), TileLayout(181, 74, 128, 128))

    val json = scala.io.Source.fromFile("../testdata/org/openeo/geotrelliscommon/DataCubeSupportSpec/test_10000.geojson", "UTF-8").mkString
    val polygons = geotrellis.vector.io.json.GeoJson.parse[geotrellis.vector.io.json.JsonFeatureCollection](json).getAllPolygons()

    val spatialKeys: Seq[SpatialKey] = polygons
      .flatMap(p => layout.mapTransform.keysForGeometry(geotrellis.vector.reproject.Reproject(p, LatLng, crs)))
      .distinct

    // ~68 acquisition dates between 2026-03-02 and 2026-09-29
    val start = ZonedDateTime.parse("2026-03-02T00:00:00Z")
    val dates = (0 until 68).map(i => start.plusDays(i * 211L / 67))
    val keys = for { date <- dates; k <- spatialKeys } yield SpaceTimeKey(k.col, k.row, date)

    println(s"spatial keys: ${spatialKeys.size}, spacetime keys: ${keys.size}")

    val (indexReduction, indices) = DatacubeSupport.optimalReductionForSparseKeys(keys, 64, 128 * 128, 8, 1)
    println(s"indexReduction: $indexReduction, partitions: ${indices.length}")

    val maxKeysPerPartition = keys
      .groupBy(k => SparseSpaceTimePartitioner.toIndex(k, indexReduction))
      .values.map(_.size).max
    println(s"max keys per partition: $maxKeysPerPartition")

    // 64 MB / 16 KB per tile = 4096 tiles, capped at 2048 records per partition
    assertTrue(maxKeysPerPartition <= 2048, s"max keys per partition $maxKeysPerPartition")
    assertTrue(maxKeysPerPartition > 128, s"partitions too small: $maxKeysPerPartition")
    assertTrue(indexReduction > 7)
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i - 1))
    }
  }

  @Test
  def optimizeReductionFewKeys(): Unit = {

    val nrBands = 2
    val tileSize = 128
    val cellTypeBits = 32
    val maxPartitionSizeInMb = 10

    var (indexReduction: Int, indices: Array[BigInt]) = DatacubeSupport.optimalReductionForSparseKeys(Seq(SpaceTimeKey(192,1472,1573344000000L),SpaceTimeKey(184,1466,1573344000000L)), maxPartitionSizeInMb, tileSize, cellTypeBits, nrBands)

    assertEquals(19, indexReduction)
    assertEquals(2,indices.length)
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i-1))
    }

  }

  @Test
  def optimizeReductionBigTiles(): Unit = {

    val nrBands = 200
    val tileSize = 1024
    val cellTypeBits = 64
    val maxPartitionSizeInMb = 1

    val (indexReduction: Int, indices: Array[BigInt]) = DatacubeSupport.optimalReductionForSparseKeys(Seq(SpaceTimeKey(192,1472,1573344000000L),SpaceTimeKey(184,1466,1573344000000L)), maxPartitionSizeInMb, tileSize, cellTypeBits, nrBands)

    assertEquals(2, indexReduction)
    assertEquals(2, indices.length)
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i-1))
    }

  }

  @Test
  def computeReductionForTileSize(): Unit = {
    // Standard 256x256 float32 single-band tile: 256 KB per tile
    // With 512 MB budget: ~2048 tiles per partition => reduction ~ log2(2048) - 1 = 10
    val reduction1 = DatacubeSupport.computeReductionForTileSize(256, 256, 32, 1, 512)
    assertTrue(reduction1 > 0, s"Expected positive reduction, got $reduction1")

    // Large tile (2460x1800, float32, 6 bands): ~100 MB per tile
    // With 512 MB budget: ~5 tiles per partition => small reduction
    val reduction2 = DatacubeSupport.computeReductionForTileSize(2460, 1800, 32, 6, 512)
    assertTrue(reduction2 >= 0, s"Expected non-negative reduction, got $reduction2")
    // Large tiles should need fewer tiles per partition than small tiles
    assertTrue(reduction2 < reduction1, s"Expected reduction for large tiles ($reduction2) < small tiles ($reduction1)")

    // Tiny 1x1 tile: more tiles per partition => higher reduction
    val reduction3 = DatacubeSupport.computeReductionForTileSize(1, 1, 8, 1, 512)
    assertTrue(reduction3 > reduction1, s"Expected higher reduction for tiny tiles ($reduction3) > ($reduction1)")
  }

  @Test
  def optimalSpatialOnlyReductionBoundsDenseCluster(): Unit = {
    val start = ZonedDateTime.parse("2024-01-01T00:00:00Z")
    val dates = (0 until 50).map(i => start.plusDays(i.toLong))
    val keys = for {
      col <- 0 until 8
      row <- 0 until 8
      date <- dates
    } yield SpaceTimeKey(col, row, date)

    // 4-band uint16 256x256 tile = 0.5 MB -> 64 MB budget = 128 tiles/partition = at most 2 spatial keys * 50 dates
    val (indexReduction, indices) =
      DatacubeSupport.optimalSpatialOnlyReductionForSparseKeys(keys, maxPartitionSizeInMb = 64, tileSize = 256 * 256, cellTypeBits = 16, bandCount = 4)

    assertEquals(1, indexReduction)
    val maxKeysPerPartition = keys
      .groupBy(k => SparseSpaceOnlyPartitioner.toIndex(k, indexReduction))
      .values.map(_.size).max
    assertTrue(maxKeysPerPartition <= 128, s"Expected <= 128 tiles/partition, got $maxKeysPerPartition")
    assertEquals(32, indices.length)
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i - 1))
    }
  }

  @Test
  def optimalSpatialOnlyReductionMergesSparseParcels(): Unit = {
    val crs = CRS.fromEpsgCode(32631)
    val layout = LayoutDefinition(Extent(467580.0, 5613200.0, 699260.0, 5707920.0), TileLayout(181, 74, 128, 128))
    val json = scala.io.Source.fromFile("../testdata/org/openeo/geotrelliscommon/DataCubeSupportSpec/test_10000.geojson", "UTF-8").mkString
    val polygons = geotrellis.vector.io.json.GeoJson.parse[geotrellis.vector.io.json.JsonFeatureCollection](json).getAllPolygons()

    val spatialKeys: Seq[SpatialKey] = polygons
      .flatMap(p => layout.mapTransform.keysForGeometry(geotrellis.vector.reproject.Reproject(p, LatLng, crs)))
      .distinct
    val start = ZonedDateTime.parse("2026-03-02T00:00:00Z")
    val dates = (0 until 68).map(i => start.plusDays(i * 211L / 67))
    val keys = for { date <- dates; k <- spatialKeys } yield SpaceTimeKey(k.col, k.row, date)

    val (indexReduction, indices) =
      DatacubeSupport.optimalSpatialOnlyReductionForSparseKeys(keys, maxPartitionSizeInMb = 64, tileSize = 128 * 128, cellTypeBits = 8, bandCount = 1)

    val maxKeysPerPartition = keys
      .groupBy(k => SparseSpaceOnlyPartitioner.toIndex(k, indexReduction))
      .values.map(_.size).max
    assertTrue(indexReduction > 0, s"Expected sparse parcels to merge buckets, got indexReduction=$indexReduction")
    assertTrue(maxKeysPerPartition <= 2048, s"Expected <= 2048 tiles/partition, got $maxKeysPerPartition")
    assertTrue(indices.length < spatialKeys.size, s"Expected fewer partitions (${indices.length}) than spatial keys (${spatialKeys.size})")
    for (i <- 1 until indices.length) {
      assertTrue(indices(i) > indices(i - 1))
    }
  }

  @Test
  def optimalSpatialOnlyReductionSingleHugeTimeseriesAndEmpty(): Unit = {
    val (emptyReduction, emptyIndices) =
      DatacubeSupport.optimalSpatialOnlyReductionForSparseKeys(Seq.empty, maxPartitionSizeInMb = 64, tileSize = 256 * 256, cellTypeBits = 16, bandCount = 4)
    assertEquals(0, emptyReduction)
    assertEquals(0, emptyIndices.length)

    // Single spatial key with 200 dates * 0.5 MB = 100 MB > 64 MB budget: stays at reduction 0
    val start = ZonedDateTime.parse("2024-01-01T00:00:00Z")
    val keys = (0 until 200).map(i => SpaceTimeKey(5, 7, start.plusDays(i.toLong)))
    val (reduction, indices) =
      DatacubeSupport.optimalSpatialOnlyReductionForSparseKeys(keys, maxPartitionSizeInMb = 64, tileSize = 256 * 256, cellTypeBits = 16, bandCount = 4)
    assertEquals(0, reduction)
    assertEquals(1, indices.length)
  }

}
