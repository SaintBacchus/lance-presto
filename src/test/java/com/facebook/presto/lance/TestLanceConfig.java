/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.facebook.presto.lance;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceConfig
{
    @Test
    public void testDefaults()
    {
        LanceConfig config = new LanceConfig();
        assertThat(config.getImpl()).isEqualTo("dir");
        assertThat(config.isSingleLevelNs()).isFalse();
        assertThat(config.getParent()).isNull();
        assertThat(config.getReadBatchSize()).isEqualTo(8192);
        assertThat(config.getMaxRowsPerFile()).isEqualTo(1_000_000);
        assertThat(config.getMaxRowsPerGroup()).isEqualTo(100_000);
        assertThat(config.getWriteBatchSize()).isEqualTo(10_000);
        assertThat(config.getCacheSessionMaxEntries()).isEqualTo(100);
        assertThat(config.getCacheSessionTtlMinutes()).isEqualTo(60);
        assertThat(config.getCacheSessionIndexCacheSizeBytes()).isNull();
        assertThat(config.getCacheSessionMetadataCacheSizeBytes()).isNull();
        assertThat(config.getCacheDatasetMaxEntries()).isEqualTo(100);
        assertThat(config.getCacheDatasetTtlMinutes()).isEqualTo(30);
    }

    @Test
    public void testSetImpl()
    {
        LanceConfig config = new LanceConfig().setImpl("rest");
        assertThat(config.getImpl()).isEqualTo("rest");
    }

    @Test
    public void testSetSingleLevelNs()
    {
        LanceConfig config = new LanceConfig().setSingleLevelNs(true);
        assertThat(config.isSingleLevelNs()).isTrue();
    }

    @Test
    public void testSetParent()
    {
        LanceConfig config = new LanceConfig().setParent("hive$catalog");
        assertThat(config.getParent()).isEqualTo("hive$catalog");
    }

    @Test
    public void testSetReadBatchSize()
    {
        LanceConfig config = new LanceConfig().setReadBatchSize(4096);
        assertThat(config.getReadBatchSize()).isEqualTo(4096);
    }

    @Test
    public void testSetWriteConfig()
    {
        LanceConfig config = new LanceConfig()
                .setMaxRowsPerFile(500_000)
                .setMaxRowsPerGroup(50_000)
                .setWriteBatchSize(5_000);

        assertThat(config.getMaxRowsPerFile()).isEqualTo(500_000);
        assertThat(config.getMaxRowsPerGroup()).isEqualTo(50_000);
        assertThat(config.getWriteBatchSize()).isEqualTo(5_000);
    }

    @Test
    public void testSetCacheConfig()
    {
        LanceConfig config = new LanceConfig()
                .setCacheSessionMaxEntries(50)
                .setCacheSessionTtlMinutes(30)
                .setCacheSessionIndexCacheSizeBytes(1024L * 1024L)
                .setCacheSessionMetadataCacheSizeBytes(512L * 1024L)
                .setCacheDatasetMaxEntries(200)
                .setCacheDatasetTtlMinutes(15);

        assertThat(config.getCacheSessionMaxEntries()).isEqualTo(50);
        assertThat(config.getCacheSessionTtlMinutes()).isEqualTo(30);
        assertThat(config.getCacheSessionIndexCacheSizeBytes()).isEqualTo(1024L * 1024L);
        assertThat(config.getCacheSessionMetadataCacheSizeBytes()).isEqualTo(512L * 1024L);
        assertThat(config.getCacheDatasetMaxEntries()).isEqualTo(200);
        assertThat(config.getCacheDatasetTtlMinutes()).isEqualTo(15);
    }

    @Test
    public void testFluentApi()
    {
        LanceConfig config = new LanceConfig()
                .setImpl("dir")
                .setSingleLevelNs(true)
                .setReadBatchSize(2048);

        assertThat(config.getImpl()).isEqualTo("dir");
        assertThat(config.isSingleLevelNs()).isTrue();
        assertThat(config.getReadBatchSize()).isEqualTo(2048);
    }
}
