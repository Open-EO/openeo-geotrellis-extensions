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
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SparkBatchJobMetadataTracker extends BatchJobMetadataTracker {

    private static final Logger logger = LoggerFactory.getLogger(SparkBatchJobMetadataTracker.class);

    private final Map<String, AccumulatorV2<Long, Long>> counters;
    private final Map<String, AccumulatorV2<Double, Double>> doubleCounters;
    private final Map<String, Set<ProductIdAndUrl>> inputProducts = new ConcurrentHashMap<>();
    private final List<AuxiliaryFile> auxiliaryFiles = Collections.synchronizedList(new ArrayList<>());

    public SparkBatchJobMetadataTracker() {
        this(new ConcurrentHashMap<>(), new ConcurrentHashMap<>());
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
        counters.computeIfAbsent(name, n -> SparkContext.getOrCreate().longAccumulator(n));
    }

    @Override
    public void registerDoubleCounter(String name) {
        doubleCounters.computeIfAbsent(name, n -> SparkContext.getOrCreate().doubleAccumulator(n));
    }

    @Override
    public void add(String name, long value) {
        AccumulatorV2<Long, Long> counter = counters.get(name);
        if (counter == null) {
            throw new IllegalArgumentException("Counter " + name + " is not registered.");
        }
        counter.add(value);
    }

    @Override
    public void add(String name, double value) {
        AccumulatorV2<Double, Double> counter = doubleCounters.get(name);
        if (counter == null) {
            throw new IllegalArgumentException("Double counter " + name + " is not registered.");
        }
        counter.add(value);
    }

    @Override
    public void addInputProductsWithUrls(String collection, List<ProductIdAndUrl> productIdAndUrls) {
        Set<ProductIdAndUrl> products = inputProducts.computeIfAbsent(
                collection, k -> Collections.synchronizedSet(new LinkedHashSet<>()));
        products.addAll(productIdAndUrls);
    }

    @Override
    public void addAuxiliaryFile(Function0<Path> writer, String mediaType) {
        auxiliaryFiles.add(new AuxiliaryFile(writer.apply(), mediaType));
    }

    @Override
    public Map<String, Object> asDict() {
        Map<String, Object> result = new HashMap<>();
        doubleCounters.forEach((key, value) -> result.put(key, value.value()));
        counters.forEach((key, value) -> result.put(key, value.value()));
        Map<String, List<ProductIdAndUrl>> linksSnapshot = new HashMap<>();
        inputProducts.forEach((collection, products) -> {
            synchronized (products) {
                linksSnapshot.put(collection, new ArrayList<>(products));
            }
        });
        // needs to go under 'derived_from' links
        result.put("links", linksSnapshot);
        synchronized (auxiliaryFiles) {
            result.put(AUXILIARY_FILES, new ArrayList<>(auxiliaryFiles));
        }
        return result;
    }
}
