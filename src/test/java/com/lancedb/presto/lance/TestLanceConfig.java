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
package com.lancedb.presto.lance;

import org.testng.annotations.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceConfig
{
    @Test
    public void testDefaults()
    {
        LanceConfig config = new LanceConfig();

        assertThat(config.getImpl()).isEqualTo("dir");
        assertThat(config.isSingleLevelNamespace()).isFalse();
        assertThat(config.getReadBatchSize()).isEqualTo(8192);
        assertThat(config.getMaxRowsPerFile()).isEqualTo(1_000_000);
        assertThat(config.getMaxRowsPerGroup()).isEqualTo(100_000);
    }

    @Test
    public void testSetters()
    {
        LanceConfig config = new LanceConfig()
                .setImpl("rest")
                .setSingleLevelNamespace(true)
                .setReadBatchSize(4096)
                .setMaxRowsPerFile(500_000)
                .setMaxRowsPerGroup(50_000);

        assertThat(config.getImpl()).isEqualTo("rest");
        assertThat(config.isSingleLevelNamespace()).isTrue();
        assertThat(config.getReadBatchSize()).isEqualTo(4096);
        assertThat(config.getMaxRowsPerFile()).isEqualTo(500_000);
        assertThat(config.getMaxRowsPerGroup()).isEqualTo(50_000);
    }
}
