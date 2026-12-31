/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.mapper;

import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.opensearch.common.lucene.BytesRefs;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.lucene.search.AutomatonQueries;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.unit.Fuzziness;
import org.opensearch.common.xcontent.support.XContentMapValues;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.analysis.IndexAnalyzers;
import org.opensearch.index.analysis.NamedAnalyzer;
import org.opensearch.index.fielddata.IndexFieldData;
import org.opensearch.index.fielddata.plain.NonPruningSortedSetOrdinalsIndexFieldData;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.aggregations.support.CoreValuesSourceType;
import org.opensearch.search.lookup.SearchLookup;
import org.opensearch.search.lookup.SourceLookup;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.opensearch.index.mapper.KeywordFieldMapper.normalizeValue;

/**
 * Mapper for the "wildcard" field type, which supports (relatively) efficient matching by wildcard, prefix, and regexp
 * queries. It's not really a "full-text" field type, but rather an "unstructured string" field type.
 *
 * @opensearch.internal
 */
public class WildcardFieldMapper extends ParametrizedFieldMapper {
    private final String nullValue;
    private final int ignoreAbove;
    private final String normalizerName;
    private final boolean hasDocValues;
    private final IndexAnalyzers indexAnalyzers;

    /**
     * The builder for the field mapper.
     *
     * @opensearch.internal
     */
    public static final class Builder extends ParametrizedFieldMapper.Builder {

        // Copy relevant parameters from KeywordFieldMapper
        private final Parameter<String> nullValue = Parameter.stringParam("null_value", false, m -> toType(m).nullValue, null)
            .acceptsNull();
        private final Parameter<Integer> ignoreAbove = Parameter.intParam(
            "ignore_above",
            true,
            m -> toType(m).ignoreAbove,
            Integer.MAX_VALUE
        );
        private final Parameter<String> normalizer = Parameter.stringParam("normalizer", false, m -> toType(m).normalizerName, "default");
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final Parameter<Boolean> hasDocValues = Parameter.docValuesParam(m -> toType(m).hasDocValues, true).alwaysSerialize();
        private final IndexAnalyzers indexAnalyzers;

        public Builder(String name, IndexAnalyzers indexAnalyzers) {
            super(name);
            this.indexAnalyzers = indexAnalyzers;
        }

        public Builder(String name) {
            this(name, null);
        }

        public WildcardFieldMapper.Builder ignoreAbove(int ignoreAbove) {
            this.ignoreAbove.setValue(ignoreAbove);
            return this;
        }

        WildcardFieldMapper.Builder normalizer(String normalizerName) {
            this.normalizer.setValue(normalizerName);
            return this;
        }

        WildcardFieldMapper.Builder nullValue(String nullValue) {
            this.nullValue.setValue(nullValue);
            return this;
        }

        public WildcardFieldMapper.Builder docValues(boolean hasDocValues) {
            this.hasDocValues.setValue(hasDocValues);
            return this;
        }

        @Override
        protected List<Parameter<?>> getParameters() {
            return Arrays.asList(nullValue, ignoreAbove, normalizer, hasDocValues, meta);
        }

        @Override
        public WildcardFieldMapper build(BuilderContext context) {
            String normalizerName = normalizer.getValue();
            NamedAnalyzer normalizer = Lucene.KEYWORD_ANALYZER;
            if ("default".equals(normalizerName) == false) {
                assert indexAnalyzers != null;
                normalizer = indexAnalyzers.getNormalizer(normalizerName);
            }

            return new WildcardFieldMapper(
                name,
                new WildcardFieldType(context.path().pathAsText(name), normalizer, this),
                multiFieldsBuilder.build(this, context),
                copyTo.build(),
                this
            );
        }

    }

    public static final int NGRAM_SIZE = 3;
    public static final String CONTENT_TYPE = "wildcard";
    public static final TypeParser PARSER = new TypeParser((n, c) -> new WildcardFieldMapper.Builder(n, c.getIndexAnalyzers()));

    protected WildcardFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        MultiFields multiFields,
        CopyTo copyTo,
        Builder builder
    ) {
        super(simpleName, mappedFieldType, multiFields, copyTo);
        this.nullValue = builder.nullValue.getValue();
        this.ignoreAbove = builder.ignoreAbove.getValue();
        this.normalizerName = builder.normalizer.getValue();
        this.hasDocValues = builder.hasDocValues.getValue();
        this.indexAnalyzers = builder.indexAnalyzers;
    }

    public int ignoreAbove() {
        return ignoreAbove;
    }

    private static final FieldType FIELD_TYPE = new FieldType();
    static {
        FIELD_TYPE.setIndexOptions(IndexOptions.DOCS);
        FIELD_TYPE.setTokenized(true);
        FIELD_TYPE.setOmitNorms(true);
        FIELD_TYPE.setStored(false);
        FIELD_TYPE.freeze();
    }

    @Override
    protected void parseCreateField(ParseContext context) throws IOException {
        String value = parseWildcardValue(context);
        if (value == null || value.length() > ignoreAbove) {
            return;
        }

        NamedAnalyzer normalizer = fieldType().normalizer();
        if (normalizer != null) {
            value = normalizeValue(normalizer, name(), value);
        }

        // convert to utf8 only once before feeding postings/dv/stored fields
        final BytesRef binaryValue = new BytesRef(value);
        Tokenizer tokenizer = new WildcardFieldTokenizer();
        tokenizer.setReader(new StringReader(value));
        context.doc().add(new Field(fieldType().name(), tokenizer, FIELD_TYPE));
        if (fieldType().hasDocValues()) {
            context.doc().add(new SortedSetDocValuesField(fieldType().name(), binaryValue));
        } else {
            if (fieldType().hasDocValues() == false) {
                createFieldNamesField(context);
            }
        }
    }

    @Override
    protected void parseCreateFieldForPluggableFormat(ParseContext context) throws IOException {
        String value = parseWildcardValue(context);
        if (value == null || value.length() > ignoreAbove) {
            return;
        }
        context.documentInput().addField(fieldType(), value);
    }

    private String parseWildcardValue(ParseContext context) throws IOException {
        if (context.externalValueSet()) {
            return context.externalValue().toString();
        }
        XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return nullValue;
        }
        return parser.textOrNull();
    }

    /**
     * Tokenizer to emit tokens to support wildcard first-phase matching.
     * <p>
     * Will emit all substrings of only 3, with 0-valued anchors for the prefix/suffix.
     * <p>
     * For example, given the string "lucene", output the following terms:
     * <p>
     * [0, 0, 'l']
     * [0, 'l', 'u']
     * ['l', 'u', 'c']
     * ['u','c','e']
     * ['c', 'e', 'n']
     * ['e', 'n', 'e']
     * ['n', 'e', 0]
     * ['e', 0, 0]
     * <p>
     * Visible for testing.
     */
    static final class WildcardFieldTokenizer extends Tokenizer {
        private final CharTermAttribute charTermAttribute = addAttribute(CharTermAttribute.class);
        private final char[] buffer = new char[NGRAM_SIZE]; // Ring buffer for up to 3 chars
        private int offset = NGRAM_SIZE - 1; // next position in buffer to store next input char

        @Override
        public void reset() throws IOException {
            super.reset();
            for (int i = 0; i < NGRAM_SIZE - 1; i++) {
                buffer[i] = 0;
            }
        }

        @Override
        public boolean incrementToken() throws IOException {
            charTermAttribute.setLength(NGRAM_SIZE);
            int c = input.read();
            c = c == -1 ? 0 : c;

            buffer[offset++ % NGRAM_SIZE] = (char) c;
            boolean has_next = false;
            for (int i = 0; i < NGRAM_SIZE; i++) {
                char curChar = buffer[(offset + i) % NGRAM_SIZE];
                charTermAttribute.buffer()[i] = curChar;
                has_next |= curChar != 0;
            }

            return has_next;
        }
    }

    /**
     * Implements the various query types over wildcard fields.
     */
    public static final class WildcardFieldType extends StringFieldType {
        private static final Set<Character> WILDCARD_SPECIAL = Set.of('?', '*', '\\');
        private static final Set<Character> REGEXP_SPECIAL = Set.of(
            '.',
            '^',
            '$',
            '*',
            '+',
            '?',
            '(',
            ')',
            '[',
            ']',
            '{',
            '}',
            '|',
            '/',
            '\\'
        );

        private final int ignoreAbove;
        private final String nullValue;

        public WildcardFieldType(String name) {
            this(name, Collections.emptyMap());
        }

        public WildcardFieldType(String name, Map<String, String> meta) {
            super(name, true, false, false, TextSearchInfo.SIMPLE_MATCH_ONLY, meta);
            setIndexAnalyzer(Lucene.KEYWORD_ANALYZER);
            this.ignoreAbove = Integer.MAX_VALUE;
            this.nullValue = null;
        }

        public WildcardFieldType(String name, NamedAnalyzer normalizer, Builder builder) {
            super(name, true, false, builder.hasDocValues.getValue(), TextSearchInfo.SIMPLE_MATCH_ONLY, builder.meta.getValue());
            setIndexAnalyzer(normalizer);
            this.ignoreAbove = builder.ignoreAbove.getValue();
            this.nullValue = builder.nullValue.getValue();
        }

        @Override
        public ValueFetcher valueFetcher(QueryShardContext context, SearchLookup searchLookup, String format) {
            // Copied from KeywordFieldMapper.KeywordFieldType
            if (format != null) {
                throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't " + "support formats.");
            }

            if (hasDocValues() && searchLookup != null) {
                return new DocValueFetcher(DocValueFormat.RAW, searchLookup.doc().getForField(this));
            }

            return sourceValueFetcher(context.sourcePath(name()), nullValue, ignoreAbove, normalizer(), name());
        }

        /**
         * Returns a supplier of the {@link ValueFetcher} that {@link WildcardMatchingQuery} uses to verify candidate
         * documents. It fetches the same values {@link #valueFetcher} would for a query-phase lookup, but resolves
         * everything it needs from {@code context} eagerly so that the returned supplier retains only index-level
         * state: an {@link IndexFieldData} (itself cached per field by the index) or the set of source paths.
         * <p>
         * This matters because a {@link WildcardMatchingQuery} can outlive the request that built it — Lucene's
         * {@code LRUQueryCache} keeps it alive as a cache key — so it must not hold onto the {@link QueryShardContext}
         * or its {@link SearchLookup}, which transitively reference the shard's {@code IndexSearcher} and segment
         * readers. See <a href="https://github.com/opensearch-project/OpenSearch/issues/22419">issue 22419</a>.
         */
        Supplier<ValueFetcher> valueFetcherSupplier(QueryShardContext context) {
            if (hasDocValues()) {
                final IndexFieldData<?> fieldData = context.getForField(this);
                return () -> new DocValueFetcher(DocValueFormat.RAW, fieldData);
            }
            // Bind every value the fetcher needs to a local so the lambda below captures no reference to this
            // field type or to the query shard context.
            final Set<String> sourcePaths = context.sourcePath(name());
            final String nullValue = this.nullValue;
            final int ignoreAbove = this.ignoreAbove;
            final NamedAnalyzer normalizer = normalizer();
            final String fieldName = name();
            ObjectMapper nested = context.nestedScope() == null ? null : context.nestedScope().getObjectMapper();
            if (nested != null) {
                final String nestedPath = nested.name();
                final BitSetProducer roots = context.bitsetFilter(Queries.newNonNestedFilter());
                final BitSetProducer children = context.bitsetFilter(nested.nestedTypeFilter());
                return () -> new ValueFetcher() {
                    private final ValueFetcher fetcher = sourceValueFetcher(sourcePaths, nullValue, ignoreAbove, normalizer, fieldName);
                    private final SourceLookup rootSource = new SourceLookup();
                    private LeafReaderContext leaf;

                    @Override
                    public void setNextReader(LeafReaderContext reader) {
                        leaf = reader;
                        fetcher.setNextReader(reader);
                    }

                    @Override
                    public List<Object> fetchValues(SourceLookup lookup) throws IOException {
                        BitSet rootBits = roots.getBitSet(leaf);
                        BitSet childBits = children.getBitSet(leaf);
                        if (rootBits == null || childBits == null) {
                            return List.of();
                        }
                        int docId = lookup.docId();
                        int rootDoc = rootBits.nextSetBit(docId);
                        if (rootDoc == DocIdSetIterator.NO_MORE_DOCS) {
                            return List.of();
                        }
                        int offset = 0;
                        for (int child = childBits.nextSetBit(rootBits.prevSetBit(docId) + 1); child < docId; child = childBits.nextSetBit(
                            child + 1
                        )) {
                            offset++;
                        }
                        // Nested documents have no _source; verify only this child's value from the root.
                        rootSource.setSegmentAndDocument(leaf, rootDoc);
                        Object source = XContentMapValues.extractValue(nestedPath, rootSource.loadSourceIfNeeded());
                        if (source instanceof List) {
                            List<?> values = (List<?>) source;
                            source = offset < values.size() ? values.get(offset) : null;
                        }
                        if (source instanceof Map == false) {
                            return List.of();
                        }
                        lookup.setSource(Collections.singletonMap(nestedPath, source));
                        return fetcher.fetchValues(lookup);
                    }
                };
            }
            return () -> sourceValueFetcher(sourcePaths, nullValue, ignoreAbove, normalizer, fieldName);
        }

        // Copied from KeywordFieldMapper.KeywordFieldType. Static so that the returned fetcher captures only the
        // arguments handed to it — see valueFetcherSupplier.
        private static SourceValueFetcher sourceValueFetcher(
            Set<String> sourcePaths,
            String nullValue,
            int ignoreAbove,
            NamedAnalyzer normalizer,
            String fieldName
        ) {
            return new SourceValueFetcher(sourcePaths, nullValue) {
                @Override
                protected String parseSourceValue(Object value) {
                    String keywordValue = value.toString();
                    if (keywordValue.length() > ignoreAbove) {
                        return null;
                    }

                    if (normalizer == null) {
                        return keywordValue;
                    }

                    try {
                        return normalizeValue(normalizer, fieldName, keywordValue);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
            };
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        NamedAnalyzer normalizer() {
            return indexAnalyzer();
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(String fullyQualifiedIndexName, Supplier<SearchLookup> searchLookup) {
            failIfNoDocValues();
            return new NonPruningSortedSetOrdinalsIndexFieldData.Builder(name(), CoreValuesSourceType.BYTES);
        }

        @Override
        public Query fuzzyQuery(
            Object value,
            Fuzziness fuzziness,
            int prefixLength,
            int maxExpansions,
            boolean transpositions,
            MultiTermQuery.RewriteMethod method,
            QueryShardContext context
        ) {
            // TODO: Not sure if we can reasonably describe a fuzzy query in terms of n-grams without exploding the cardinality
            throw new IllegalArgumentException(
                "Can only use fuzzy queries on keyword and text fields - not on [" + name() + "] which is of type [" + typeName() + "]"
            );
        }

        @Override
        public Query prefixQuery(String value, MultiTermQuery.RewriteMethod method, boolean caseInsensitive, QueryShardContext context) {
            // Escape the user's * ? \ so they match as normal characters
            return wildcardQuery(quoteWildcard(value) + "*", method, caseInsensitive, context);
        }

        @Override
        public Query normalizedWildcardQuery(String value, MultiTermQuery.RewriteMethod method, QueryShardContext context) {
            return wildcardQuery(value, method, false, context);
        }

        @Override
        public Query wildcardQuery(String value, MultiTermQuery.RewriteMethod method, boolean caseInsensitive, QueryShardContext context) {
            NamedAnalyzer normalizer = normalizer();
            if (normalizer != null) {
                value = normalizeWildcardPattern(name(), value, normalizer);
            }
            final String finalValue;
            if (caseInsensitive) {
                // Use ROOT locale, as it seems to be consistent with AutomatonQueries.toCaseInsensitiveChar.
                finalValue = value.toLowerCase(Locale.ROOT);
            } else {
                finalValue = value;
            }
            Predicate<String> matchPredicate;
            Automaton automaton = WildcardQuery.toAutomaton(new Term(name(), finalValue), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
            CompiledAutomaton compiledAutomaton = new CompiledAutomaton(automaton);
            if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE) {
                // when type equals SINGLE, #compiledAutomaton.runAutomaton is null
                matchPredicate = s -> {
                    if (caseInsensitive) {
                        s = s.toLowerCase(Locale.ROOT);
                    }
                    return s.equals(performEscape(finalValue, false));
                };
            } else if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL) {
                return existsQuery(context);
            } else if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE) {
                return new MatchNoDocsQuery("Wildcard expression matches nothing");
            } else {
                matchPredicate = s -> {
                    if (caseInsensitive) {
                        s = s.toLowerCase(Locale.ROOT);
                    }
                    BytesRef valueBytes = BytesRefs.toBytesRef(s);
                    return compiledAutomaton.runAutomaton.run(valueBytes.bytes, valueBytes.offset, valueBytes.length);
                };
            }

            Set<String> requiredNGrams = getRequiredNGrams(finalValue, false);
            Query approximation;
            if (requiredNGrams.isEmpty()) {
                // This only happens when all characters are wildcard characters (* or ?),
                // or it's only contains sequential characters less than NGRAM_SIZE (which defaults to 3).
                if (findNonWildcardSequence(value, 0) != value.length() || value.length() == 0 || value.contains("?")) {
                    approximation = this.existsQuery(context);
                } else {
                    return existsQuery(context);
                }
            } else {
                // Use a bounded approximation when there are many required n-grams
                if (RequiredTermsQuery.isConditionRequiredTermsQuery(requiredNGrams.size())) {
                    approximation = new RequiredTermsQuery(name(), requiredNGrams, caseInsensitive);
                } else {
                    approximation = matchAllTermsQuery(name(), requiredNGrams, caseInsensitive);
                }
            }
            return new WildcardMatchingQuery(
                name(),
                approximation,
                matchPredicate,
                value,
                0,
                caseInsensitive ? RegExp.ASCII_CASE_INSENSITIVE : 0,
                context,
                this
            );
        }

        // Package-private for testing
        static Set<String> getRequiredNGrams(String value, boolean regexpMode) {
            Set<String> terms = new HashSet<>();

            if (value.isEmpty()) {
                return terms;
            }

            int pos = 0;
            String rawSequence = null;
            String currentSequence = null;
            char[] buffer = new char[NGRAM_SIZE];
            List<String> possiblePrefixTerms = new ArrayList<>();
            if (!value.startsWith("?") && !value.startsWith("*")) {
                // Can add prefix term
                rawSequence = getNonWildcardSequence(value, 0);
                currentSequence = performEscape(rawSequence, regexpMode);

                // buffer[0] is automatically set to 0
                Arrays.fill(buffer, (char) 0);
                int startIdx = Math.max(NGRAM_SIZE - currentSequence.length(), 1);
                for (int j = 0; j < currentSequence.length() && j < NGRAM_SIZE - 1; j++) {
                    buffer[startIdx + j] = currentSequence.charAt(j);
                }

                terms.add(new String(buffer));
            } else {
                pos = findNonWildcardSequence(value, pos);
                rawSequence = getNonWildcardSequence(value, pos);
            }
            while (pos < value.length()) {
                boolean isEndOfValue = pos + rawSequence.length() == value.length();
                currentSequence = performEscape(rawSequence, regexpMode);

                if (currentSequence.length() >= NGRAM_SIZE) {
                    for (int i = 0; i < currentSequence.length() - NGRAM_SIZE + 1; i++) {
                        terms.add(currentSequence.substring(i, i + 3));
                    }
                } else if (isEndOfValue != true && currentSequence.isEmpty() == false) {
                    possiblePrefixTerms.add(currentSequence);
                }
                if (isEndOfValue) {
                    // This is the end of the input. We can attach a suffix anchor.
                    // special case when we should generate '0xxxxxxx0', where we have (NGRAM_SIZE - 2) * x
                    Arrays.fill(buffer, (char) 0);
                    if (pos == 0 && currentSequence.length() == NGRAM_SIZE - 2) {
                        for (int i = 0; i < currentSequence.length(); i++) {
                            buffer[i + 1] = currentSequence.charAt(i);
                        }
                        terms.add(new String(buffer));
                        Arrays.fill(buffer, (char) 0);
                    }
                    int rightStartIdx = NGRAM_SIZE - currentSequence.length() - 2;
                    rightStartIdx = rightStartIdx < 0 ? NGRAM_SIZE - 2 : rightStartIdx;
                    for (int j = 0; j < currentSequence.length() && j < NGRAM_SIZE - 1; j++) {
                        buffer[rightStartIdx - j] = currentSequence.charAt(currentSequence.length() - j - 1);
                    }
                    terms.add(new String(buffer));
                }
                pos = findNonWildcardSequence(value, pos + rawSequence.length());
                rawSequence = getNonWildcardSequence(value, pos);
            }

            if (terms.isEmpty()) {
                // If there are 3-gram terms, keep the first phase selective with shorter prefix terms.
                terms.addAll(possiblePrefixTerms);
            }

            return terms;
        }

        private static String getNonWildcardSequence(String value, int startFrom) {
            int consecutiveBackslashes = 0;
            for (int i = startFrom; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c == '\\') {
                    consecutiveBackslashes++;
                } else {
                    if ((c == '?' || c == '*') && consecutiveBackslashes % 2 == 0) {
                        return value.substring(startFrom, i);
                    }
                    consecutiveBackslashes = 0;
                }
            }
            // Made it to the end. No more wildcards.
            return value.substring(startFrom);
        }

        private static int findNonWildcardSequence(String value, int startFrom) {
            for (int i = startFrom; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c != '?' && c != '*') {
                    return i;
                }
            }
            return value.length();
        }

        /**
         * reversed process of quoteWildcard
         * @param str target string
         * @param regexpMode whether is used for regexp escape
         * @return string before escaped
         */
        private static String performEscape(String str, boolean regexpMode) {
            final StringBuilder sb = new StringBuilder();
            final Set<Character> targetChars = regexpMode ? REGEXP_SPECIAL : WILDCARD_SPECIAL;

            for (int i = 0; i < str.length(); i++) {
                if (str.charAt(i) == '\\' && (i + 1) < str.length()) {
                    char c = str.charAt(i + 1);
                    if (targetChars.contains(c)) {
                        i++;
                    }
                }
                sb.append(str.charAt(i));
            }
            return sb.toString();
        }

        /**
         * manually escape instead of call String.replace for better performance
         * only for term query
         * @param str target string
         * @return escaped string
         */
        private static String quoteWildcard(String str) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < str.length(); i++) {
                if (WILDCARD_SPECIAL.contains(str.charAt(i))) {
                    sb.append('\\');
                }
                sb.append(str.charAt(i));
            }
            return sb.toString();
        }

        @Override
        public Query regexpQuery(
            String value,
            int syntaxFlags,
            int matchFlags,
            int maxDeterminizedStates,
            MultiTermQuery.RewriteMethod method,
            QueryShardContext context
        ) {
            NamedAnalyzer normalizer = normalizer();
            final String finalValue = normalizer != null ? value = normalizer.normalize(name(), value).utf8ToString() : value;
            final boolean caseInsensitive = matchFlags == RegExp.ASCII_CASE_INSENSITIVE;

            RegExp regExp = new RegExp(finalValue, syntaxFlags, matchFlags);
            Automaton automaton = Operations.determinize(regExp.toAutomaton(), maxDeterminizedStates);
            CompiledAutomaton compiledAutomaton = new CompiledAutomaton(automaton);

            Predicate<String> regexpPredicate;
            if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.ALL) {
                return existsQuery(context);
            } else if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.NONE) {
                return new MatchNoDocsQuery("Regular expression matches nothing");
            } else if (compiledAutomaton.type == CompiledAutomaton.AUTOMATON_TYPE.SINGLE) {
                // when type equals SINGLE, #compiledAutomaton.runAutomaton is null
                // Compare with the one value the regexp matches, not with the pattern text
                final String singleValue = compiledAutomaton.term.utf8ToString();
                regexpPredicate = s -> {
                    if (caseInsensitive) {
                        s = s.toLowerCase(Locale.ROOT);
                    }
                    return s.equals(singleValue);
                };
            } else {
                regexpPredicate = s -> {
                    BytesRef valueBytes = BytesRefs.toBytesRef(s);
                    return compiledAutomaton.runAutomaton.run(valueBytes.bytes, valueBytes.offset, valueBytes.length);
                };
            }

            List<String> possiblePrefixTerms = new ArrayList<>();
            Query approximation = regexpToQuery(name(), regExp, caseInsensitive, possiblePrefixTerms);
            if (approximation instanceof MatchAllDocsQuery) {
                if (possiblePrefixTerms.isEmpty()) {
                    approximation = existsQuery(context);
                } else {
                    String prefixTerm = possiblePrefixTerms.get(0);
                    for (int i = 1; i < possiblePrefixTerms.size(); i++) {
                        String candidate = possiblePrefixTerms.get(i);
                        if (candidate.length() > prefixTerm.length()) {
                            prefixTerm = candidate;
                        }
                    }
                    if (caseInsensitive) {
                        approximation = AutomatonQueries.caseInsensitivePrefixQuery(new Term(name(), prefixTerm));
                    } else {
                        approximation = new PrefixQuery(new Term(name(), prefixTerm));
                    }
                }
            }
            return new WildcardMatchingQuery(
                name(),
                approximation,
                regexpPredicate,
                "/" + finalValue + "/",
                syntaxFlags,
                matchFlags,
                context,
                this
            );
        }

        /**
         * Implement the match rules described in <a href="https://swtch.com/~rsc/regexp/regexp4.html">Regular Expression Matching with a Trigram Index</a>.
         *
         * @param fieldName name of the wildcard field
         * @param regExp a parsed node in the {@link RegExp} tree
         * @return a query that matches on the known required parts of the given regular expression
         */
        private static Query regexpToQuery(String fieldName, RegExp regExp, boolean caseInsensitive, List<String> possiblePrefixTerms) {
            BooleanQuery query;
            if (Objects.requireNonNull(regExp.kind) == RegExp.Kind.REGEXP_UNION) {
                List<Query> clauses = new ArrayList<>();
                while (regExp.exp1.kind == RegExp.Kind.REGEXP_UNION) {
                    clauses.add(regexpToQuery(fieldName, regExp.exp2, caseInsensitive, null));
                    regExp = regExp.exp1;
                }
                clauses.add(regexpToQuery(fieldName, regExp.exp2, caseInsensitive, null));
                clauses.add(regexpToQuery(fieldName, regExp.exp1, caseInsensitive, null));
                BooleanQuery.Builder builder = new BooleanQuery.Builder();
                for (int i = clauses.size() - 1; i >= 0; i--) {
                    Query clause = clauses.get(i);
                    if (clause instanceof MatchAllDocsQuery) {
                        return clause;
                    }
                    builder.add(clause, BooleanClause.Occur.SHOULD);
                }
                query = builder.build();
            } else if (regExp.kind == RegExp.Kind.REGEXP_STRING) {
                Set<String> requiredNGrams = getRequiredNGrams("*" + regExp.s + "*", true);
                // Defer required-terms selection to rewrite time to limit the number of approximation clauses.
                if (RequiredTermsQuery.isConditionRequiredTermsQuery(requiredNGrams.size())) {
                    return new RequiredTermsQuery(fieldName, requiredNGrams, caseInsensitive);
                }
                BooleanQuery.Builder builder = new BooleanQuery.Builder();
                for (String string : requiredNGrams) {
                    if (string.length() == NGRAM_SIZE) {
                        final Query subQuery;
                        if (caseInsensitive) {
                            subQuery = AutomatonQueries.caseInsensitiveTermQuery(new Term(fieldName, string));
                        } else {
                            subQuery = new TermQuery(new Term(fieldName, string));
                        }
                        builder.add(subQuery, BooleanClause.Occur.FILTER);
                    } else if (possiblePrefixTerms != null) {
                        assert string.length() < NGRAM_SIZE;
                        possiblePrefixTerms.add(string);
                    }
                }
                query = builder.build();
            } else if (regExp.kind == RegExp.Kind.REGEXP_CONCATENATION) {
                List<Query> clauses = new ArrayList<>();
                while (regExp.exp1.kind == RegExp.Kind.REGEXP_CONCATENATION) {
                    clauses.add(regexpToQuery(fieldName, regExp.exp2, caseInsensitive, possiblePrefixTerms));
                    regExp = regExp.exp1;
                }
                clauses.add(regexpToQuery(fieldName, regExp.exp2, caseInsensitive, possiblePrefixTerms));
                clauses.add(regexpToQuery(fieldName, regExp.exp1, caseInsensitive, possiblePrefixTerms));
                BooleanQuery.Builder builder = new BooleanQuery.Builder();
                for (int i = clauses.size() - 1; i >= 0; i--) {
                    Query clause = clauses.get(i);
                    if (!(clause instanceof MatchAllDocsQuery)) {
                        builder.add(clause, BooleanClause.Occur.FILTER);
                    }
                }
                query = builder.build();
            } else if ((regExp.kind == RegExp.Kind.REGEXP_REPEAT_MIN || regExp.kind == RegExp.Kind.REGEXP_REPEAT_MINMAX)
                && regExp.min > 0) {
                    return regexpToQuery(fieldName, regExp.exp1, caseInsensitive, possiblePrefixTerms);
                } else if (regExp.kind == RegExp.Kind.REGEXP_CHAR && possiblePrefixTerms != null) {
                    possiblePrefixTerms.add(String.valueOf((char) regExp.c));
                    return MatchAllDocsQuery.INSTANCE;
                } else {
                    return MatchAllDocsQuery.INSTANCE;
                }
            if (query.clauses().size() == 1) {
                return query.iterator().next().query();
            } else if (query.clauses().size() == 0) {
                return MatchAllDocsQuery.INSTANCE;
            }
            return query;
        }

        @Override
        public Query rangeQuery(Object lowerTerm, Object upperTerm, boolean includeLower, boolean includeUpper, QueryShardContext context) {
            throw new UnsupportedOperationException("TODO");
        }

        @Override
        public Query termQueryCaseInsensitive(Object value, QueryShardContext context) {
            return wildcardQuery(quoteWildcard(BytesRefs.toString(value)), MultiTermQuery.CONSTANT_SCORE_REWRITE, true, context);
        }

        @Override
        public Query termQuery(Object value, QueryShardContext context) {
            return wildcardQuery(quoteWildcard(BytesRefs.toString(value)), MultiTermQuery.CONSTANT_SCORE_REWRITE, false, context);
        }

        @Override
        public Query termsQuery(List<?> values, QueryShardContext context) {
            BooleanQuery.Builder builder = new BooleanQuery.Builder();
            Set<String> expectedValues = new HashSet<>();
            StringBuilder pattern = new StringBuilder();
            for (Object value : values) {
                String stringVal = BytesRefs.toString(value);
                builder.add(
                    matchAllTermsQuery(name(), getRequiredNGrams(quoteWildcard(stringVal), false), false),
                    BooleanClause.Occur.SHOULD
                );
                expectedValues.add(stringVal);
                if (pattern.length() > 0) {
                    pattern.append('|');
                }
                pattern.append(stringVal);
            }
            return new WildcardMatchingQuery(name(), builder.build(), expectedValues::contains, pattern.toString(), 0, 0, context, this);
        }

        private static BooleanQuery matchAllTermsQuery(String fieldName, Set<String> terms, boolean caseInsensitive) {
            BooleanQuery.Builder matchAllTermsBuilder = new BooleanQuery.Builder();
            Query query;
            for (String term : terms) {
                if (term.length() == NGRAM_SIZE) {
                    if (caseInsensitive) {
                        query = AutomatonQueries.caseInsensitiveTermQuery(new Term(fieldName, term));
                    } else {
                        query = new TermQuery(new Term(fieldName, term));
                    }
                } else {
                    assert term.length() < NGRAM_SIZE;
                    if (caseInsensitive) {
                        query = AutomatonQueries.caseInsensitivePrefixQuery(new Term(fieldName, term));
                    } else {
                        query = new PrefixQuery(new Term(fieldName, term));
                    }
                }
                matchAllTermsBuilder.add(query, BooleanClause.Occur.FILTER);
            }
            return matchAllTermsBuilder.build();
        }
    }

    /**
     * Custom two-phase query type for queries over the wildcard field. The expected behavior is that a first-phase
     * query provides the best possible filter over the indexed trigrams, while the second phase matcher eliminates
     * false positives by evaluating the true field value.
     */
    static class WildcardMatchingQuery extends Query {
        private static final long MATCH_COST_ESTIMATE = 1000L;

        private final String fieldName;
        private final Query firstPhaseQuery;
        private final Predicate<String> secondPhaseMatcher;
        private final String patternString; // For toString
        /**
         * {@link RegExp} syntax and match flags the {@link #secondPhaseMatcher} was compiled with. They take part in
         * {@link #equals(Object)} because the matcher itself is a lambda that cannot be compared, and the pattern
         * alone does not always pin down which documents the matcher accepts: a case-sensitive and a
         * case-insensitive regexp {@code a|b}, for instance, both approximate with the field's exists query and
         * share the pattern string, yet match different documents. Treating those two as equal would let the query
         * cache answer one with the other's documents.
         */
        private final int syntaxFlags;
        private final int matchFlags;
        /**
         * Resolved from the {@link QueryShardContext} at construction time and {@code null} when the query was
         * built without one. Such a query can be compared, hashed and rewritten, but not searched: see
         * {@link #createWeight(IndexSearcher, ScoreMode, float)}.
         */
        private final Supplier<ValueFetcher> valueFetcherSupplier;

        public WildcardMatchingQuery(
            String fieldName,
            Query firstPhaseQuery,
            Predicate<String> secondPhaseMatcher,
            String patternString,
            int syntaxFlags,
            int matchFlags,
            QueryShardContext context,
            WildcardFieldType fieldType
        ) {
            this.fieldName = Objects.requireNonNull(fieldName);
            this.firstPhaseQuery = Objects.requireNonNull(firstPhaseQuery);
            this.secondPhaseMatcher = Objects.requireNonNull(secondPhaseMatcher);
            this.patternString = Objects.requireNonNull(patternString);
            this.syntaxFlags = syntaxFlags;
            this.matchFlags = matchFlags;
            if (context != null) {
                this.valueFetcherSupplier = fieldType.valueFetcherSupplier(context);
            } else {
                this.valueFetcherSupplier = null;
            }
        }

        private WildcardMatchingQuery(
            String fieldName,
            Query firstPhaseQuery,
            Predicate<String> secondPhaseMatcher,
            String patternString,
            int syntaxFlags,
            int matchFlags,
            Supplier<ValueFetcher> valueFetcherSupplier
        ) {
            this.fieldName = fieldName;
            this.firstPhaseQuery = firstPhaseQuery;
            this.secondPhaseMatcher = secondPhaseMatcher;
            this.patternString = patternString;
            this.syntaxFlags = syntaxFlags;
            this.matchFlags = matchFlags;
            this.valueFetcherSupplier = valueFetcherSupplier;
        }

        @Override
        public String toString(String s) {
            return "WildcardMatchingQuery(" + fieldName + ":\"" + patternString + "\")";
        }

        @Override
        public void visit(QueryVisitor queryVisitor) {
            firstPhaseQuery.visit(queryVisitor);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            WildcardMatchingQuery that = (WildcardMatchingQuery) o;
            return syntaxFlags == that.syntaxFlags
                && matchFlags == that.matchFlags
                && Objects.equals(fieldName, that.fieldName)
                && Objects.equals(firstPhaseQuery, that.firstPhaseQuery)
                && Objects.equals(patternString, that.patternString);
        }

        @Override
        public int hashCode() {
            return Objects.hash(fieldName, firstPhaseQuery, patternString, syntaxFlags, matchFlags);
        }

        @Override
        public Query rewrite(IndexSearcher indexSearcher) throws IOException {
            Query rewriteFirstPhase = firstPhaseQuery.rewrite(indexSearcher);
            if (rewriteFirstPhase != firstPhaseQuery) {
                return new WildcardMatchingQuery(
                    fieldName,
                    rewriteFirstPhase,
                    secondPhaseMatcher,
                    patternString,
                    syntaxFlags,
                    matchFlags,
                    valueFetcherSupplier
                );
            }
            return this;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
            if (valueFetcherSupplier == null) {
                throw new IllegalStateException(
                    "Cannot search "
                        + this
                        + ": the query was built without a QueryShardContext, so field values cannot be fetched to verify candidates"
                );
            }
            Weight firstPhaseWeight = firstPhaseQuery.createWeight(searcher, scoreMode, boost);
            return new ConstantScoreWeight(this, boost) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                    ScorerSupplier firstPhaseSupplier = firstPhaseWeight.scorerSupplier(context);
                    if (firstPhaseSupplier == null) {
                        return null;
                    }
                    return new ScorerSupplier() {
                        @Override
                        public Scorer get(long leadCost) throws IOException {
                            Scorer approximateScorer = firstPhaseSupplier.get(leadCost);
                            DocIdSetIterator approximation = approximateScorer.iterator();
                            // A fresh SourceLookup and ValueFetcher per scorer: ValueFetcher.setNextReader and
                            // SourceLookup are not thread safe, and a scorer is confined to one slice.
                            SourceLookup sourceLookup = new SourceLookup();
                            final ValueFetcher valueFetcher = valueFetcherSupplier.get();
                            valueFetcher.setNextReader(context);

                            TwoPhaseIterator twoPhaseIterator = new TwoPhaseIterator(approximation) {
                                @Override
                                public boolean matches() throws IOException {
                                    sourceLookup.setSegmentAndDocument(context, approximation.docID());
                                    List<?> values = valueFetcher.fetchValues(sourceLookup);
                                    for (Object value : values) {
                                        if (secondPhaseMatcher.test(value.toString())) {
                                            return true;
                                        }
                                    }
                                    return false;
                                }

                                @Override
                                public float matchCost() {
                                    return MATCH_COST_ESTIMATE;
                                }
                            };
                            return new ConstantScoreScorer(score(), scoreMode, twoPhaseIterator);
                        }

                        @Override
                        public long cost() {
                            long firstPhaseCost = firstPhaseSupplier.cost();
                            if (firstPhaseCost >= Long.MAX_VALUE / MATCH_COST_ESTIMATE) {
                                return Long.MAX_VALUE;
                            }
                            return firstPhaseCost * MATCH_COST_ESTIMATE;
                        }
                    };
                }

                @Override
                public boolean isCacheable(LeafReaderContext leafReaderContext) {
                    // Safe because the query holds no request- or shard-scoped state: the value fetcher supplier
                    // resolves index-level data up front (see WildcardFieldType#valueFetcherSupplier), and equal
                    // queries select the same documents on a given segment (see #equals). Segments are immutable, so
                    // a cached bitset stays valid for the life of the cache entry.
                    return true;
                }
            };
        }

        // ---------------------------------------------------------------------------------------------
        // Visible for testing only. Nothing below is used by production code.
        // ---------------------------------------------------------------------------------------------

        Predicate<String> getSecondPhaseMatcher() {
            return secondPhaseMatcher;
        }
    }

    @Override
    public WildcardFieldType fieldType() {
        return (WildcardFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public ParametrizedFieldMapper.Builder getMergeBuilder() {
        return new Builder(simpleName(), indexAnalyzers).init(this);
    }

    private static WildcardFieldMapper toType(FieldMapper in) {
        return (WildcardFieldMapper) in;
    }

    @Override
    protected void canDeriveSourceInternal() {
        if (this.ignoreAbove != Integer.MAX_VALUE || !Objects.equals(this.normalizerName, "default")) {
            throw new UnsupportedOperationException(
                "Unable to derive source for [" + name() + "] with " + "ignore_above and/or normalizer set"
            );
        }
        checkDocValuesForDerivedSource();
    }

    /**
     * 1. Doc values must be enabled to derive the source, later we can add explicit stored field in case of
     *    derived source, so that we can always derive source even if doc values are disabled
     * <p>
     * Support:
     *    1. If "ignore_above" is set in the field mapping, then we won't be supporting derived source for now,
     *       considering for these cases we will need to have explicit stored field.
     *    2. If "normalizer" is set in the field mapping, then also we won't support derived source, as with
     *       normalizer it is hard to regenerate original source
     * <p>
     * Considerations:
     *    1. When using doc values, for multi value field, result would be deduplicated and in sorted order
     */
    @Override
    protected DerivedFieldGenerator derivedFieldGenerator() {
        return new DerivedFieldGenerator(mappedFieldType, new SortedSetDocValuesFetcher(mappedFieldType, simpleName()) {
            @Override
            public Object convert(Object value) {
                if (value == null) {
                    return null;
                }
                BytesRef binaryValue = (BytesRef) value;
                return binaryValue.utf8ToString();
            }
        }, null) {
            @Override
            public FieldValueType getDerivedFieldPreference() {
                return FieldValueType.DOC_VALUES;
            }
        };
    }

    /**
     * An approximation query for wildcard and regular expression patterns
     * that selects a bounded set of required terms during rewriting
     */
    static final class RequiredTermsQuery extends Query {

        private static final int MAX_REQUIRED_TERMS = 16;
        private static final Comparator<Candidate> BEST_FIRST = Comparator.comparingLong((Candidate candidate) -> candidate.frequency)
            .thenComparing(candidate -> candidate.text);

        private final String fieldName;
        private final Set<String> requiredTerms;
        private final boolean caseInsensitive;

        public RequiredTermsQuery(String fieldName, Set<String> requiredTerms, boolean caseInsensitive) {
            this.fieldName = fieldName;
            this.requiredTerms = requiredTerms;
            this.caseInsensitive = caseInsensitive;

            if (this.requiredTerms == null || this.requiredTerms.isEmpty()) {
                throw new IllegalArgumentException("RequiredTermsQuery needs at least one term");
            }
        }

        static boolean isConditionRequiredTermsQuery(int size) {
            return Math.min(MAX_REQUIRED_TERMS, IndexSearcher.getMaxClauseCount()) <= size;
        }

        @Override
        public String toString(String field) {
            return "RequiredTermsQuery(" + fieldName + ":\"" + requiredTerms + "\")";
        }

        // TODO: Evaluate per-segment term selection in ScorerSupplier in a follow-up PR.
        @Override
        public Query rewrite(IndexSearcher indexSearcher) throws IOException {
            IndexReader indexReader = indexSearcher.getIndexReader();
            int limit = Math.min(MAX_REQUIRED_TERMS, IndexSearcher.getMaxClauseCount());
            List<Terms> segmentTerms = new ArrayList<>();
            for (LeafReaderContext leaf : indexReader.leaves()) {
                Terms terms = leaf.reader().terms(fieldName);
                if (terms != null) {
                    segmentTerms.add(terms);
                }
            }

            PriorityQueue<Candidate> queue = new PriorityQueue<>(limit, BEST_FIRST.reversed());
            for (String requiredTerm : requiredTerms) {
                long maxFrequency = queue.size() < limit ? Long.MAX_VALUE : queue.peek().frequency;
                long frequency;
                if (caseInsensitive) {
                    frequency = caseInsensitiveFrequency(segmentTerms, requiredTerm, maxFrequency);
                } else {
                    frequency = caseSensitiveFrequency(indexReader, segmentTerms, requiredTerm, maxFrequency);
                }
                if (frequency > maxFrequency) continue;
                Candidate candidate = new Candidate(requiredTerm, frequency);
                if (frequency == 0) {
                    queue.clear();
                    queue.add(candidate);
                    return buildQuery(queue);
                }
                queue.add(candidate);
                if (queue.size() > limit) {
                    queue.poll();
                }
            }
            return buildQuery(queue);
        }

        @Override
        public void visit(QueryVisitor visitor) {
            visitor.visitLeaf(this);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            RequiredTermsQuery that = (RequiredTermsQuery) o;
            return fieldName.equals(that.fieldName)
                && requiredTerms.equals(that.requiredTerms)
                && Objects.equals(caseInsensitive, that.caseInsensitive);
        }

        @Override
        public int hashCode() {
            return Objects.hash(classHash(), fieldName, requiredTerms, caseInsensitive);
        }

        private Query buildQuery(PriorityQueue<Candidate> queue) {
            BooleanQuery.Builder builder = new BooleanQuery.Builder();
            while (!queue.isEmpty()) {
                Candidate candidate = queue.poll();
                Term term = new Term(fieldName, candidate.text);
                Query query;
                if (candidate.text.length() < NGRAM_SIZE) {
                    query = caseInsensitive ? AutomatonQueries.caseInsensitivePrefixQuery(term) : new PrefixQuery(term);
                } else {
                    query = caseInsensitive ? AutomatonQueries.caseInsensitiveTermQuery(term) : new TermQuery(term);
                }
                builder.add(query, BooleanClause.Occur.FILTER);
            }
            return builder.build();
        }

        private static long caseInsensitiveFrequency(List<Terms> segmentTerms, String text, long maxFrequency) throws IOException {
            Automaton automaton;
            if (text.length() < NGRAM_SIZE) {
                automaton = AutomatonQueries.caseInsensitivePrefix(text);
            } else {
                automaton = AutomatonQueries.toCaseInsensitiveString(text);
            }
            return matchingFrequency(segmentTerms, new CompiledAutomaton(automaton), maxFrequency);
        }

        private long caseSensitiveFrequency(IndexReader reader, List<Terms> segmentTerms, String text, long maxFrequency)
            throws IOException {
            if (text.length() == NGRAM_SIZE) {
                return reader.docFreq(new Term(fieldName, text));
            }
            CompiledAutomaton automaton = new CompiledAutomaton(PrefixQuery.toAutomaton(new BytesRef(text)), false, true, true);
            return matchingFrequency(segmentTerms, automaton, maxFrequency);
        }

        private static long matchingFrequency(List<Terms> segmentTerms, CompiledAutomaton compiledAutomaton, long maxFrequency)
            throws IOException {
            long frequency = 0;
            for (Terms segmentTerm : segmentTerms) {
                TermsEnum matchedTermEnum = compiledAutomaton.getTermsEnum(segmentTerm);
                while (matchedTermEnum.next() != null) {
                    frequency += matchedTermEnum.docFreq();
                    // This candidate can no longer improve the selected set.
                    if (frequency > maxFrequency) {
                        return frequency;
                    }
                }
            }
            return frequency;
        }

        private record Candidate(String text, long frequency) {
        }
    }
}
