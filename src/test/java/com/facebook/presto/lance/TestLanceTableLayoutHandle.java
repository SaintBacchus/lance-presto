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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceTableLayoutHandle
{
    @Test
    public void testConstruction()
    {
        LanceTableHandle tableHandle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(tableHandle);

        assertThat(layoutHandle.getTableHandle()).isEqualTo(tableHandle);
    }

    @Test
    public void testEquality()
    {
        LanceTableHandle th1 = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        LanceTableHandle th2 = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);

        LanceTableLayoutHandle lh1 = new LanceTableLayoutHandle(th1);
        LanceTableLayoutHandle lh2 = new LanceTableLayoutHandle(th2);

        assertThat(lh1).isEqualTo(lh2);
        assertThat(lh1.hashCode()).isEqualTo(lh2.hashCode());
    }

    @Test
    public void testEqualsSameInstance()
    {
        LanceTableHandle th = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        LanceTableLayoutHandle lh = new LanceTableLayoutHandle(th);
        assertThat(lh).isEqualTo(lh);
    }

    @Test
    public void testEqualsNullAndDifferentClass()
    {
        LanceTableHandle th = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        LanceTableLayoutHandle lh = new LanceTableLayoutHandle(th);
        assertThat(lh).isNotEqualTo(null);
        assertThat(lh).isNotEqualTo("not a layout handle");
    }

    @Test
    public void testToString()
    {
        LanceTableHandle tableHandle = new LanceTableHandle(
                "default", "mytable", "/p", List.of("mytable"), Map.of(), null);
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(tableHandle);

        assertThat(layoutHandle.toString()).contains("mytable");
    }
}
