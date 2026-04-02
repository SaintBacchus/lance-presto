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

import com.facebook.presto.spi.session.PropertyMetadata;
import com.google.common.collect.ImmutableList;

import java.util.List;

import static com.facebook.presto.spi.session.PropertyMetadata.stringProperty;

public final class LanceTableProperties
{
    public static final String VECTOR_COLUMNS = "vector_columns";

    private LanceTableProperties() {}

    public static List<PropertyMetadata<?>> getTableProperties()
    {
        return ImmutableList.of(
                stringProperty(
                        VECTOR_COLUMNS,
                        "Comma-separated list of vector columns with dimensions, format: 'column1:dim1, column2:dim2'",
                        null,
                        false));
    }
}
