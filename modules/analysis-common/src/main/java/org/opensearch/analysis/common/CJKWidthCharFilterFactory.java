/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analysis.common;

import org.apache.lucene.analysis.cjk.CJKWidthCharFilter;
import org.opensearch.common.settings.Settings;
import org.opensearch.env.Environment;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.analysis.AbstractCharFilterFactory;
import org.opensearch.index.analysis.NormalizingCharFilterFactory;

import java.io.Reader;

/**
 * Folds full-width ASCII to basic Latin and half-width katakana to full-width katakana before tokenization.
 */
public class CJKWidthCharFilterFactory extends AbstractCharFilterFactory implements NormalizingCharFilterFactory {

    CJKWidthCharFilterFactory(IndexSettings indexSettings, Environment env, String name, Settings settings) {
        super(indexSettings, name);
    }

    @Override
    public Reader create(Reader reader) {
        return new CJKWidthCharFilter(reader);
    }
}
