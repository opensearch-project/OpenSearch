/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.analysis;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.ja.JapaneseKatakanaUppercaseFilter;
import org.opensearch.common.settings.Settings;
import org.opensearch.env.Environment;
import org.opensearch.index.IndexSettings;

/**
 * Converts small katakana (sutegana) to their normal-sized forms, so that variant spellings match.
 */
public class KuromojiKatakanaUppercaseFilterFactory extends AbstractTokenFilterFactory implements NormalizingTokenFilterFactory {

    public KuromojiKatakanaUppercaseFilterFactory(IndexSettings indexSettings, Environment environment, String name, Settings settings) {
        super(indexSettings, name, settings);
    }

    @Override
    public TokenStream create(TokenStream tokenStream) {
        return new JapaneseKatakanaUppercaseFilter(tokenStream);
    }
}
