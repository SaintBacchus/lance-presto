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

public class TestLanceHandleResolver
{
    @Test
    public void testTableHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getTableHandleClass()).isEqualTo(LanceTableHandle.class);
    }

    @Test
    public void testTableLayoutHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getTableLayoutHandleClass()).isEqualTo(LanceTableLayoutHandle.class);
    }

    @Test
    public void testColumnHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getColumnHandleClass()).isEqualTo(LanceColumnHandle.class);
    }

    @Test
    public void testSplitClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getSplitClass()).isEqualTo(LanceSplit.class);
    }

    @Test
    public void testTransactionHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getTransactionHandleClass()).isEqualTo(LanceTransactionHandle.class);
    }

    @Test
    public void testOutputTableHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getOutputTableHandleClass()).isEqualTo(LanceWritableTableHandle.class);
    }

    @Test
    public void testInsertTableHandleClass()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getInsertTableHandleClass()).isEqualTo(LanceWritableTableHandle.class);
    }
}
