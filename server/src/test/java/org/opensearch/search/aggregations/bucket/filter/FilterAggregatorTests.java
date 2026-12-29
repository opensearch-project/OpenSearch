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

package org.opensearch.search.aggregations.bucket.filter;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.opensearch.index.mapper.DocCountFieldMapper;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.Aggregator.BucketComparator;
import org.opensearch.search.aggregations.AggregatorTestCase;
import org.opensearch.search.aggregations.LeafBucketCollector;
import org.opensearch.search.aggregations.support.AggregationInspectionHelper;
import org.opensearch.search.sort.SortOrder;
import org.junit.Before;

import java.io.IOException;

import static java.util.Collections.singleton;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class FilterAggregatorTests extends AggregatorTestCase {
    private MappedFieldType fieldType;

    @Before
    public void setUpTest() throws Exception {
        super.setUp();
        fieldType = new KeywordFieldMapper.KeywordFieldType("field");
    }

    public void testEmpty() throws Exception {
        Directory directory = newDirectory();
        RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory);
        indexWriter.close();
        IndexReader indexReader = DirectoryReader.open(directory);
        IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
        QueryBuilder filter = QueryBuilders.termQuery("field", randomAlphaOfLength(5));
        FilterAggregationBuilder builder = new FilterAggregationBuilder("test", filter);
        InternalFilter response = searchAndReduce(indexSearcher, MatchAllDocsQuery.INSTANCE, builder, fieldType);
        assertEquals(response.getDocCount(), 0);
        assertFalse(AggregationInspectionHelper.hasValue(response));
        indexReader.close();
        directory.close();
    }

    public void testRandom() throws Exception {
        Directory directory = newDirectory();
        RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory);
        int numDocs = randomIntBetween(100, 200);
        int maxTerm = randomIntBetween(10, 50);
        int[] expectedBucketCount = new int[maxTerm];
        Document document = new Document();
        for (int i = 0; i < numDocs; i++) {
            if (frequently()) {
                // make sure we have more than one segment to test the merge
                indexWriter.commit();
            }
            int value = randomInt(maxTerm - 1);
            expectedBucketCount[value] += 1;
            document.add(new Field("field", Integer.toString(value), KeywordFieldMapper.Defaults.FIELD_TYPE));
            indexWriter.addDocument(document);
            document.clear();
        }
        indexWriter.close();

        IndexReader indexReader = DirectoryReader.open(directory);
        IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
        try {

            int value = randomInt(maxTerm - 1);
            QueryBuilder filter = QueryBuilders.termQuery("field", Integer.toString(value));
            FilterAggregationBuilder builder = new FilterAggregationBuilder("test", filter);

            final InternalFilter response = searchAndReduce(indexSearcher, MatchAllDocsQuery.INSTANCE, builder, fieldType);
            assertEquals(response.getDocCount(), (long) expectedBucketCount[value]);
            if (expectedBucketCount[value] > 0) {
                assertTrue(AggregationInspectionHelper.hasValue(response));
            } else {
                assertFalse(AggregationInspectionHelper.hasValue(response));
            }
        } finally {
            indexReader.close();
            directory.close();
        }
    }

    public void testBucketComparator() throws IOException {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
                indexWriter.addDocument(singleton(new Field("field", "1", KeywordFieldMapper.Defaults.FIELD_TYPE)));
            }
            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
                FilterAggregationBuilder builder = new FilterAggregationBuilder("test", new MatchAllQueryBuilder()).subAggregation(
                    new FilterAggregationBuilder("sub", new MatchAllQueryBuilder())
                );
                FilterAggregator agg = createAggregator(builder, indexSearcher, fieldType);
                agg.preCollection();
                LeafBucketCollector collector = agg.getLeafCollector(indexReader.leaves().get(0));
                collector.collect(0, 0);
                collector.collect(0, 0);
                collector.collect(0, 1);
                BucketComparator c = agg.bucketComparator(null, SortOrder.ASC);
                assertThat(c.compare(0, 1), greaterThan(0));
                assertThat(c.compare(1, 0), lessThan(0));
                c = agg.bucketComparator("doc_count", SortOrder.ASC);
                assertThat(c.compare(0, 1), greaterThan(0));
                assertThat(c.compare(1, 0), lessThan(0));
                Exception e = expectThrows(
                    IllegalArgumentException.class,
                    () -> agg.bucketComparator("garbage", randomFrom(SortOrder.values()))
                );
                assertThat(
                    e.getMessage(),
                    equalTo(
                        "Ordering on a single-bucket aggregation can only be done on its doc_count. "
                            + "Either drop the key (a la \"test\") or change it to \"doc_count\" (a la \"test.doc_count\") or \"key\"."
                    )
                );
            }
        }
    }

    public void testWeightCountPrecomputeMatchAll() throws Exception {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
                Document document = new Document();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
                document.clear();
                document.add(new Field("field", "bar", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
                indexWriter.commit();
                document.clear();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
            }
            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
                FilterAggregationBuilder builder = new FilterAggregationBuilder("test", QueryBuilders.termQuery("field", "foo"));
                FilterAggregator agg = createAggregator(new MatchAllDocsQuery(), builder, indexSearcher, createIndexSettings(), fieldType);
                agg.preCollection();
                for (var leaf : indexReader.leaves()) {
                    expectThrows(CollectionTerminatedException.class, () -> agg.getLeafCollector(leaf));
                }
                agg.postCollection();
                InternalFilter response = (InternalFilter) agg.buildAggregations(new long[] { 0 })[0];
                assertEquals(2, response.getDocCount());
            }
        }
    }

    public void testWeightCountPrecomputeWithQuery() throws Exception {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
                Document document = new Document();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
                document.clear();
                document.add(new Field("field", "bar", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
                indexWriter.commit();
                document.clear();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
            }
            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
                Query query = new TermQuery(new Term("field", "foo"));
                FilterAggregationBuilder builder = new FilterAggregationBuilder("test", QueryBuilders.termQuery("field", "foo"));
                InternalFilter response = searchAndReduce(indexSearcher, query, builder, fieldType);
                assertEquals(2, response.getDocCount());
            }
        }
    }

    public void testWeightCountSkippedWithSubAgg() throws Exception {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
                Document document = new Document();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
                document.clear();
                document.add(new Field("field", "bar", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
            }
            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
                FilterAggregationBuilder builder = new FilterAggregationBuilder("test", QueryBuilders.termQuery("field", "foo"))
                    .subAggregation(new FilterAggregationBuilder("sub", new MatchAllQueryBuilder()));
                FilterAggregator agg = createAggregator(new MatchAllDocsQuery(), builder, indexSearcher, createIndexSettings(), fieldType);
                agg.preCollection();
                assertNotNull(agg.getLeafCollector(indexReader.leaves().get(0)));

                InternalFilter response = searchAndReduce(indexSearcher, new MatchAllDocsQuery(), builder, fieldType);
                assertEquals(1, response.getDocCount());
                InternalFilter sub = response.getAggregations().get("sub");
                assertEquals(1, sub.getDocCount());
            }
        }
    }

    public void testWeightCountSkippedWithDocCountField() throws Exception {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter indexWriter = new RandomIndexWriter(random(), directory)) {
                Document document = new Document();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                document.add(new NumericDocValuesField(DocCountFieldMapper.NAME, 5));
                indexWriter.addDocument(document);
                document.clear();
                document.add(new Field("field", "foo", KeywordFieldMapper.Defaults.FIELD_TYPE));
                indexWriter.addDocument(document);
            }
            try (IndexReader indexReader = DirectoryReader.open(directory)) {
                IndexSearcher indexSearcher = newSearcher(indexReader, true, true);
                FilterAggregationBuilder builder = new FilterAggregationBuilder("test", QueryBuilders.termQuery("field", "foo"));
                FilterAggregator agg = createAggregator(new MatchAllDocsQuery(), builder, indexSearcher, createIndexSettings(), fieldType);
                agg.preCollection();
                assertNotNull(agg.getLeafCollector(indexReader.leaves().get(0)));

                InternalFilter response = searchAndReduce(indexSearcher, new MatchAllDocsQuery(), builder, fieldType);
                assertEquals(6, response.getDocCount());
            }
        }
    }
}
