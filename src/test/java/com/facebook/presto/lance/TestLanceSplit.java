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

import com.facebook.presto.spi.schedule.NodeSelectionStrategy;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceSplit
{
    @Test
    public void testBasicConstruction()
    {
        LanceSplit split = new LanceSplit(List.of(0, 1, 2));
        assertThat(split.getFragments()).containsExactly(0, 1, 2);
    }

    @Test
    public void testSingleFragment()
    {
        LanceSplit split = new LanceSplit(List.of(42));
        assertThat(split.getFragments()).containsExactly(42);
    }

    @Test
    public void testEmptyFragments()
    {
        LanceSplit split = new LanceSplit(List.of());
        assertThat(split.getFragments()).isEmpty();
    }

    @Test
    public void testNodeSelectionStrategy()
    {
        LanceSplit split = new LanceSplit(List.of(0));
        assertThat(split.getNodeSelectionStrategy()).isEqualTo(NodeSelectionStrategy.NO_PREFERENCE);
    }

    @Test
    public void testPreferredNodes()
    {
        LanceSplit split = new LanceSplit(List.of(0));
        assertThat(split.getPreferredNodes(null)).isEmpty();
    }

    @Test
    public void testInfo()
    {
        LanceSplit split = new LanceSplit(List.of(1, 2, 3));
        assertThat(split.getInfoMap()).containsKey("fragments");
    }

    @Test
    public void testGetInfo()
    {
        LanceSplit split = new LanceSplit(List.of(1));
        Object info = split.getInfo();
        assertThat(info).isNotNull();
    }

    @Test
    public void testToString()
    {
        LanceSplit split = new LanceSplit(List.of(5));
        assertThat(split.toString()).contains("5");
    }
}
