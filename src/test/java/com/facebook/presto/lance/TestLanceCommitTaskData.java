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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceCommitTaskData
{
    @Test
    public void testConstruction()
    {
        LanceCommitTaskData data = new LanceCommitTaskData(
                List.of("frag1", "frag2"), 1024L, 100L);

        assertThat(data.getFragmentsJson()).containsExactly("frag1", "frag2");
        assertThat(data.getWrittenBytes()).isEqualTo(1024L);
        assertThat(data.getRowCount()).isEqualTo(100L);
    }

    @Test
    public void testEmptyFragments()
    {
        LanceCommitTaskData data = new LanceCommitTaskData(List.of(), 0L, 0L);
        assertThat(data.getFragmentsJson()).isEmpty();
        assertThat(data.getWrittenBytes()).isEqualTo(0L);
        assertThat(data.getRowCount()).isEqualTo(0L);
    }
}
