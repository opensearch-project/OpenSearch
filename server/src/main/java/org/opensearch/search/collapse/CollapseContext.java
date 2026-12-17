/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.search.collapse;

import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.grouping.CollapsingTopDocsCollector;
import org.opensearch.common.annotation.PublicApi;
import org.opensearch.common.util.BigArrays;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.NumberFieldMapper;
import org.opensearch.index.query.InnerHitBuilder;

import java.util.List;

/**
 * Context used for field collapsing
 *
 * @opensearch.api
 */
@PublicApi(since = "1.0.0")
public class CollapseContext {
    private final String fieldName;
    private final MappedFieldType fieldType;
    private final List<InnerHitBuilder> innerHits;

    public CollapseContext(String fieldName, MappedFieldType fieldType, List<InnerHitBuilder> innerHits) {
        this.fieldName = fieldName;
        this.fieldType = fieldType;
        this.innerHits = innerHits;
    }

    /**
     * The requested field name to collapse on.
     */
    public String getFieldName() {
        return fieldName;
    }

    /** The field type used for collapsing **/
    public MappedFieldType getFieldType() {
        return fieldType;
    }

    /** The inner hit options to expand the collapsed results **/
    public List<InnerHitBuilder> getInnerHit() {
        return innerHits;
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing without search_after support.
     *
     * @param sort The sort order for collapsed groups
     * @param topN Maximum number of collapsed groups to collect
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(Sort sort, int topN) {
        return createTopDocs(sort, topN, null, Integer.MAX_VALUE, BigArrays.NON_RECYCLING_INSTANCE);
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing without search_after support.
     *
     * @param sort               The sort order for collapsed groups
     * @param topN               Maximum number of collapsed groups to collect
     * @param totalHitsThreshold The total hit count up to which an accurate count is required.
     *                           Once exceeded the collector may set a minimum competitive score.
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(Sort sort, int topN, int totalHitsThreshold) {
        return createTopDocs(sort, topN, null, totalHitsThreshold, BigArrays.NON_RECYCLING_INSTANCE);
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing with search_after support.
     *
     * @param sort The sort order for collapsed groups (must match collapse field for search_after)
     * @param topN Maximum number of collapsed groups to collect
     * @param searchAfter The last sort value from previous page for pagination
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(Sort sort, int topN, FieldDoc searchAfter) {
        return createTopDocs(sort, topN, searchAfter, Integer.MAX_VALUE, BigArrays.NON_RECYCLING_INSTANCE);
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing with search_after support.
     *
     * @param sort The sort order for collapsed groups (must match collapse field for search_after)
     * @param topN Maximum number of collapsed groups to collect
     * @param searchAfter The last sort value from previous page for pagination
     * @param bigArrays Accounts keyword collapse ord-cache memory against the request circuit breaker
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(Sort sort, int topN, FieldDoc searchAfter, BigArrays bigArrays) {
        return createTopDocs(sort, topN, searchAfter, Integer.MAX_VALUE, bigArrays);
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing with search_after support.
     *
     * @param sort               The sort order for collapsed groups (must match collapse field for search_after)
     * @param topN               Maximum number of collapsed groups to collect
     * @param searchAfter        The last sort value from previous page for pagination
     * @param totalHitsThreshold The total hit count up to which an accurate count is required.
     *                           Once exceeded the collector may set a minimum competitive score.
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(Sort sort, int topN, FieldDoc searchAfter, int totalHitsThreshold) {
        return createTopDocs(sort, topN, searchAfter, totalHitsThreshold, BigArrays.NON_RECYCLING_INSTANCE);
    }

    /**
     * Creates a CollapsingTopDocsCollector for field collapsing with search_after support.
     *
     * @param sort               The sort order for collapsed groups (must match collapse field for search_after)
     * @param topN               Maximum number of collapsed groups to collect
     * @param searchAfter        The last sort value from previous page for pagination
     * @param totalHitsThreshold The total hit count up to which an accurate count is required.
     *                           Once exceeded the collector may set a minimum competitive score.
     * @param bigArrays          Accounts keyword collapse ord-cache memory against the request circuit breaker
     * @return CollapsingTopDocsCollector instance based on field type
     * @throws IllegalStateException if field type is not keyword or numeric
     */
    public CollapsingTopDocsCollector<?> createTopDocs(
        Sort sort,
        int topN,
        FieldDoc searchAfter,
        int totalHitsThreshold,
        BigArrays bigArrays
    ) {
        if (fieldType != null && fieldType.unwrap() instanceof KeywordFieldMapper.KeywordFieldType) {
            return CollapsingTopDocsCollector.createKeyword(fieldName, fieldType, sort, topN, searchAfter, totalHitsThreshold, bigArrays);
        } else if (fieldType != null && fieldType.unwrap() instanceof NumberFieldMapper.NumberFieldType) {
            return CollapsingTopDocsCollector.createNumeric(fieldName, fieldType, sort, topN, searchAfter, totalHitsThreshold);
        } else {
            throw new IllegalStateException(
                "unsupported type for collapse field " + fieldName + ", only keywords and numbers are accepted"
            );
        }
    }
}
