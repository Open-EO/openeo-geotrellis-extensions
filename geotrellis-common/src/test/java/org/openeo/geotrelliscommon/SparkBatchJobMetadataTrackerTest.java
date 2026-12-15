package org.openeo.geotrelliscommon;

import org.junit.jupiter.api.Test;
import org.openeo.geotrelliscommon.BatchJobMetadataTracker.ProductIdAndUrl;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SparkBatchJobMetadataTrackerTest {

    @Test
    @SuppressWarnings("unchecked")
    void testDeduplicatesInputProductsPreservingOrder() {
        SparkBatchJobMetadataTracker tracker = new SparkBatchJobMetadataTracker();
        ProductIdAndUrl p1 = new ProductIdAndUrl("S2A_1", "https://catalogue/S2A_1");
        ProductIdAndUrl p2 = new ProductIdAndUrl("S2A_2", "https://catalogue/S2A_2");
        ProductIdAndUrl p3 = new ProductIdAndUrl("S2A_3", "https://catalogue/S2A_3");

        tracker.addInputProductsWithUrls("SENTINEL2_L2A", Arrays.asList(p1, p2));
        // Overlapping shard registers p2 again plus p3
        tracker.addInputProductsWithUrls("SENTINEL2_L2A", Arrays.asList(
                new ProductIdAndUrl("S2A_2", "https://catalogue/S2A_2"),
                p3,
                new ProductIdAndUrl("S2A_1", "https://catalogue/S2A_1")
        ));
        tracker.addInputProducts("SENTINEL1_GRD", Arrays.asList("S1A_1", "S1A_1", "S1A_2"));

        Map<String, List<ProductIdAndUrl>> links =
                (Map<String, List<ProductIdAndUrl>>) tracker.asDict().get("links");
        List<String> s2Ids = links.get("SENTINEL2_L2A").stream()
                .map(ProductIdAndUrl::getId)
                .collect(Collectors.toList());
        List<String> s1Ids = links.get("SENTINEL1_GRD").stream()
                .map(ProductIdAndUrl::getId)
                .collect(Collectors.toList());

        assertEquals(Arrays.asList("S2A_1", "S2A_2", "S2A_3"), s2Ids);
        assertEquals(Arrays.asList("S1A_1", "S1A_2"), s1Ids);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testConcurrentInputProductRegistrationIsThreadSafeAndDeduplicated() throws Exception {
        SparkBatchJobMetadataTracker tracker = new SparkBatchJobMetadataTracker();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int shard = 0; shard < 32; shard++) {
                final int shardIdx = shard;
                tasks.add(() -> {
                    List<ProductIdAndUrl> batch = new ArrayList<>();
                    for (int i = 0; i < 20; i++) {
                        // Overlapping product IDs across concurrent shards
                        String id = "PROD_" + ((shardIdx + i) % 25);
                        batch.add(new ProductIdAndUrl(id, "https://catalogue/" + id));
                    }
                    tracker.addInputProductsWithUrls("SENTINEL2_L2A", batch);
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdown();
        }

        Map<String, List<ProductIdAndUrl>> links =
                (Map<String, List<ProductIdAndUrl>>) tracker.asDict().get("links");
        List<String> ids = links.get("SENTINEL2_L2A").stream()
                .map(ProductIdAndUrl::getId)
                .collect(Collectors.toList());

        Set<String> expected = new HashSet<>();
        for (int i = 0; i < 25; i++) {
            expected.add("PROD_" + i);
        }
        assertEquals(25, ids.size());
        assertEquals(expected, new HashSet<>(ids));
    }
}
