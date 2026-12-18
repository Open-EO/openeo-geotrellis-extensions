package org.openeo.geotrellis

import com.fasterxml.jackson.databind.ObjectMapper
import geotrellis.raster.{BitArrayTile, ByteArrayFiller, ByteArrayTile, ByteConstantNoDataCellType, DoubleArrayTile, IntArrayTile, ShortArrayTile, ShortConstantNoDataCellType, Tile, isNoData}
import org.apache.commons.io.IOUtils
import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals, assertNotNull, assertTrue}
import org.junit.jupiter.api.Test

import java.nio.charset.Charset
import java.util
import scala.collection.mutable.ArrayBuffer

class OpenEOProcessGraphBuilderTest {

  private def dummyMap(keys: String*): util.HashMap[String, AnyRef] = {
    val m = new util.HashMap[String, AnyRef]
    for (key <- keys) {
      m.put(key, "dummy")
    }
    m
  }


  @Test
  def createMultiply(): Unit = {
    val visitor = new GeotrellisTileProcessGraphVisitor().create()
    val builder = new OpenEOProcessScriptBuilder
    builder.defaultDataParameterName_$eq("data")
    builder.defaultInputDataType_$eq(ByteConstantNoDataCellType.toString)
    visitor.builder.defaultDataParameterName_$eq("data")
    visitor.builder.defaultInputDataType_$eq(ByteConstantNoDataCellType.toString)
    val args = dummyMap("x", "y")
    val operator = "multiply"
    builder.expressionStart(operator, args)
    visitor.enterProcess(operator,args)
    builder.argumentStart("x")
    visitor.enterArgument("x")
    builder.fromParameter("data")
    visitor.fromParameter("data")
    builder.argumentEnd()
    visitor.leaveArgument()
    builder.constantArgument("y", 10)
    visitor.constantArgument("y", 10)
    assertEquals(visitor.builder.processStack, builder.processStack)
    assertEquals(visitor.builder.typeStack.head("x"), builder.typeStack.head("x"))
    val yTypeBuilder = builder.typeStack.head("y")
    assertNotNull(yTypeBuilder)
    val yTypeVisitor = visitor.builder.typeStack.head("y")
    assertNotNull(yTypeVisitor)
    builder.expressionEnd(operator, args)
    visitor.leaveProcess(operator, args)
    val transformationBuilder = builder.generateFunction()
    val transformationVisitor = visitor.builder.generateFunction()
    val tile1 = fillByteArrayTile(3, 3, 9, -10, 11, 12)
    val tile2 = fillByteArrayTile(3, 3, 5, 6, 7, 8)
    val tiles = ArrayBuffer(tile1,tile2)
    val resultBuilder = transformationBuilder.apply(tiles.toSeq)
    val resultVisitor = transformationVisitor.apply(tiles.toSeq)
    assertTileEquals(resultBuilder.head,resultVisitor.head)
    assertTileEquals(resultVisitor.apply(1),resultBuilder.apply(1))
  }

  def fillByteArrayTile(cols: Int, rows: Int, values: Int *):ByteArrayTile = {
    val tile = ByteArrayTile.ofDim(cols, rows);
    for (i <- 0 until  Math.min(cols * rows, values.length)){
      tile.set(i % cols, i / cols, values(i));
    }
    tile;
  }

  def assertTileEquals(expected: Tile, actual: Tile):Unit = {
    assertEquals(expected.cols, actual.cols)
    assertEquals(expected.rows, actual.rows)
    assertEquals(expected.cellType, actual.cellType)
    assertArrayEquals(expected.toArray(), actual.toArray())
  }

  def fillShortArrayTile(cols: Int, rows: Int, values: Int *)= {
    val tile: ShortArrayTile = ShortArrayTile.ofDim(cols, rows)
    for (i <- 0 until Math.min(cols * rows, values.length)) {
      tile.set(i % cols, i / cols, values(i))
    }
    tile
  }


  @Test
  def testDereferenceNode(): Unit = {
    val graphPath = IOUtils.toString(getClass.getResource("/org/openeo/geotrellis/ProcessGraphBuilderGraph.json"), Charset.defaultCharset())
    val expectedPath = IOUtils.toString(getClass.getResource("/org/openeo/geotrellis/ProcessGraphBuilderDereference.json"), Charset.defaultCharset())
    val processgraph = new ObjectMapper().readValue(graphPath, classOf[util.Map[String, Any]])
    val expected = new ObjectMapper().readValue(expectedPath, classOf[util.Map[String, Any]])
    val visitor = (new GeotrellisTileProcessGraphVisitor).create()
    val graph = processgraph.get("process_graph") match {
      case m: util.Map[_, _] => m.asInstanceOf[util.Map[String, Object]]
    }
    val topNodeName = visitor.dereferenceFromNodeArguments(graph)
    assert(topNodeName == "divide1")
    val topNode = graph.get(topNodeName).asInstanceOf[util.Map[String,Any]]
    assert(topNode.getOrDefault("result",false) == true)
    val result = graph == expected
    assert(result)
  }

  @Test
  def testArrayFind(): Unit = {
    val transformation = org.openeo.geotrellis.testutil.fromUrl(getClass.getResource("/org/openeo/geotrellis/testArrayFindProcessGraph.json"))
    val tile0 = ByteArrayTile.fill(10.toByte, 4, 4)
    val tile1 = ByteArrayTile.fill(5.toByte, 4, 4)
    val result = transformation.apply(Seq(tile0, tile1))
    val expectedResult = ByteArrayTile.fill(1.toByte, 4, 4)
    assertTileEquals(expectedResult.convert(ShortConstantNoDataCellType), result.head)
  }

  @Test
  def testArrayContains(): Unit = {
    val transformation = org.openeo.geotrellis.testutil.fromUrl(getClass.getResource("/org/openeo/geotrellis/testArrayContainsProcessGraph.json"))
    val tile0 = ByteArrayTile.fill(10.toByte, 4, 4)
    val tile1 = ByteArrayTile.fill(5.toByte, 4, 4)
    val result = transformation.apply(Seq(tile0, tile1))
    val expectedResult = new BitArrayTile(Array.ofDim[Byte](((4 * 4) + 7) / 8).fill(255.toByte), 4, 4) // BitArrayTile.fill(1, 4, 4) seems bugged
    assertTileEquals(expectedResult, result.head)
  }


  @Test
  def testAcceptDict(): Unit ={
    val graphPath = IOUtils.toString(getClass.getResource("/org/openeo/geotrellis/ProcessGraphBuilderGraph.json"), Charset.defaultCharset())
    val visitor = (new GeotrellisTileProcessGraphVisitor).create()
    val graph = new ObjectMapper().readValue(graphPath,classOf[util.Map[String,Object]])
    visitor._acceptDict(graph)
    val processes = visitor.processes
    assert(processes.size==4)
    for (process <- processes) {
      print(process)
    }

    assert(true)
  }

  @Test
  def testModulo(): Unit = {
    val transformation = org.openeo.geotrellis.testutil.fromUrl(getClass.getResource("/org/openeo/geotrellis/testModuloProcessGraph.json"))
    val tile0 = ByteArrayTile.fill(16.toByte, 4, 4)
    val tile1 = ByteArrayTile.fill(17.toByte, 4, 4)
    val tile2 = DoubleArrayTile.fill(17.5, 4, 4)
    val result: Seq[Tile] = transformation.apply(Seq(tile0, tile1))
    assertTileEquals(IntArrayTile.fill(0, 4, 4), result(0))
    assertTileEquals(IntArrayTile.fill(1, 4, 4), result(1))

    val resultDouble: Seq[Tile] = transformation.apply(Seq(tile2))
    assertTileEquals(DoubleArrayTile.fill(1.5, 4, 4), resultDouble.head)

    // NoData propagation: input tiles filled entirely with NoData should yield NoData output
    val noDataIntTile = ByteArrayTile.empty(4, 4) // cells are ByteConstantNoDataCellType NoData
    val resultNoDataInt: Seq[Tile] = transformation.apply(Seq(noDataIntTile))
    assertTrue(resultNoDataInt.head.toArray().forall(isNoData(_)), "Expected all int cells to be NoData")

    val noDataDoubleTile = DoubleArrayTile.empty(4, 4) // cells are Double NaN (NoData)
    val resultNoDataDouble: Seq[Tile] = transformation.apply(Seq(noDataDoubleTile))
    assertTrue(resultNoDataDouble.head.toArrayDouble().forall(isNoData(_)), "Expected all double cells to be NoData")
  }

}