package org.openeo.geotrelliscommon;

import org.apache.spark.SparkContext;
import org.apache.spark.util.AccumulatorV2;
import org.apache.spark.util.DoubleAccumulator;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Function0;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SparkBatchJobMetadataTracker extends BatchJobMetadataTracker {

    private static final Logger logger = LoggerFactory.getLogger(SparkBatchJobMetadataTracker.class);

    private final Map<String, AccumulatorV2<Long, Long>> counters;
    private final Map<String, AccumulatorV2<Double, Double>> doubleCounters;
    private Map<String, List<ProductIdAndUrl>> inputProducts = new HashMap<>();
    private List<AuxiliaryFile> auxiliaryFiles = new ArrayList<>();

    public SparkBatchJobMetadataTracker() {
        this(new HashMap<>(), new HashMap<>());
    }

    private SparkBatchJobMetadataTracker(Map<String, AccumulatorV2<Long, Long>> counters,
                                         Map<String, AccumulatorV2<Double, Double>> doubleCounters) {
        this.counters = counters;
        this.doubleCounters = doubleCounters;
    }

    @Override
    public BatchJobMetadataTracker executorView() {
        return new SparkBatchJobMetadataTracker(counters, doubleCounters);
    }

    @Override
    public void registerCounter(String name) {
        if (!counters.containsKey(name)) {
            LongAccumulator acc = SparkContext.getOrCreate().longAccumulator(name);
            counters.put(name, acc);
        }
    }

    @Override
    public void registerDoubleCounter(String name) {
        if (!doubleCounters.containsKey(name)) {
            DoubleAccumulator acc = SparkContext.getOrCreate().doubleAccumulator(name);
            doubleCounters.put(name, acc);
        }
    }

    @Override
    public void add(String name, long value) {
        if (!counters.containsKey(name)) {
            throw new IllegalArgumentException("Counter " + name + " is not registered.");
        }
        counters.get(name).add(value);
    }

    @Override
    public void add(String name, double value) {
        if (!doubleCounters.containsKey(name)) {
            throw new IllegalArgumentException("Double counter " + name + " is not registered.");
        }
        doubleCounters.get(name).add(value);
    }

    @Override
    public void addInputProductsWithUrls(String collection, List<ProductIdAndUrl> productIdAndUrls) {
        inputProducts.merge(collection, productIdAndUrls,(v1, v2) -> Stream.concat(v1.stream(),v2.stream()).collect(Collectors.toList()));
    }

    @Override
    public void addAuxiliaryFile(Function0<Path> writer, String mediaType) {
        auxiliaryFiles.add(new AuxiliaryFile(writer.apply(), mediaType));
    }

    @Override
    public Map<String, Object> asDict() {
        Map<String, Object> result = new HashMap<>();
        doubleCounters.forEach((key, value) -> {
            result.put(key, value.value());
        });
        counters.forEach((key, value) -> {
            result.put(key, value.value());
        });
        //needs to go under 'derived-from links
        result.put("links", inputProducts);
        result.put(AUXILIARY_FILES, auxiliaryFiles);
        return result;
    }
}
