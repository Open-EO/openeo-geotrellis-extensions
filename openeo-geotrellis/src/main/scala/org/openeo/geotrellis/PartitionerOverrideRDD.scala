package org.openeo.geotrellis

import org.apache.spark.rdd.RDD
import org.apache.spark.{Partition, Partitioner, TaskContext}

import scala.reflect.ClassTag

/**
 * Narrow view on `prev` that reports `part` as its partitioner, e.g. to replace a partitioner with an equivalent one
 * that carries more information (such as the keys of a sparse partitioner) without a shuffle.
 * Only valid if `part` assigns every key of `prev` to the partition it is already in.
 */
class PartitionerOverrideRDD[K: ClassTag, V: ClassTag](prev: RDD[(K, V)], part: Partitioner) extends RDD[(K, V)](prev) {
  require(prev.partitions.length == part.numPartitions,
    s"PartitionerOverrideRDD: ${prev.partitions.length} partitions do not match partitioner with ${part.numPartitions} partitions")

  override val partitioner: Option[Partitioner] = Some(part)

  override def compute(split: Partition, context: TaskContext): Iterator[(K, V)] = firstParent[(K, V)].iterator(split, context)

  override protected def getPartitions: Array[Partition] = firstParent[(K, V)].partitions
}
