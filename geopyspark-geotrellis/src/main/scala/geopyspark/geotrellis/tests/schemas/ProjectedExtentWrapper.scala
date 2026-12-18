package geopyspark.geotrellis.tests.schemas

import geopyspark.geotrellis._
import geopyspark.geotrellis.testkit._
import geopyspark.util._
import geotrellis.proj4._
import geotrellis.vector._
import org.apache.spark._
import org.apache.spark.api.java.JavaRDD
import org.apache.spark.rdd.RDD
import protos.extentMessages._

object ProjectedExtentWrapper extends Wrapper2[ProjectedExtent, ProtoProjectedExtent]{
  def testOut(sc: SparkContext): JavaRDD[Array[Byte]] =
    PythonTranslator.toPython[ProjectedExtent, ProtoProjectedExtent](testRdd(sc))

  def testIn(rdd: RDD[Array[Byte]]): Unit =
    PythonTranslator.fromPython[ProjectedExtent, ProtoProjectedExtent](rdd, ProtoProjectedExtent.parseFrom)

  def testRdd(sc: SparkContext): RDD[ProjectedExtent] = {
    val arr = Array(
      ProjectedExtent(Extent(0, 0, 1, 1), CRS.fromEpsgCode(2004)),
      ProjectedExtent(Extent(1, 2, 3, 4), CRS.fromEpsgCode(2004)),
      ProjectedExtent(Extent(5, 6, 7, 8), CRS.fromEpsgCode(2004)))
    sc.parallelize(arr.toIndexedSeq)
  }
}
