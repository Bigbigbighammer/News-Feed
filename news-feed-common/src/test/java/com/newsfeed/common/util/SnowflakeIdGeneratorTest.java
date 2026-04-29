package com.newsfeed.common.util;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SnowflakeIdGeneratorTest {
    private final SnowflakeIdGenerator generator = new SnowflakeIdGenerator(1, 1);

    @Test
    void shouldGenerateUniqueIds() {
        Set<Long> ids = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            long id = generator.nextId(12345L);
            ids.add(id);
        }
        assertThat(ids).hasSize(10000);
    }

    @Test
    void shouldEmbedGeneFromUserId() {
        long userId = 12345L;
        long postId = generator.nextId(userId);
        int gene = (int) (postId & 0x3F);
        int expectedGene = (int) (userId % 64);
        assertThat(gene).isEqualTo(expectedGene);
    }

    @Test
    void shouldGenerateMonotonicIds() {
        long prev = generator.nextId(1L);
        for (int i = 0; i < 1000; i++) {
            long next = generator.nextId(1L);
            assertThat(next).isGreaterThan(prev);
            prev = next;
        }
    }

    @Test
    void shouldSupportMultiThreadGeneration() throws Exception {
        Set<Long> ids = java.util.concurrent.ConcurrentHashMap.newKeySet();
        int threadCount = 10;
        int idsPerThread = 1000;
        Thread[] threads = new Thread[threadCount];

        for (int t = 0; t < threadCount; t++) {
            final long uid = t + 1;
            threads[t] = new Thread(() -> {
                for (int i = 0; i < idsPerThread; i++) {
                    ids.add(generator.nextId(uid));
                }
            });
            threads[t].start();
        }
        for (Thread t : threads) t.join();

        assertThat(ids).hasSize(threadCount * idsPerThread);
    }
}
