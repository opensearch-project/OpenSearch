/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dsl.query;

import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.opensearch.dsl.TestUtils;
import org.opensearch.dsl.converter.ConversionContext;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.test.OpenSearchTestCase;

public class MatchNoneQueryTranslatorTests extends OpenSearchTestCase {

    public void testConvertsMatchNoneToFalseLiteral() {
        ConversionContext ctx = TestUtils.createContext();
        MatchNoneQueryTranslator translator = new MatchNoneQueryTranslator();

        RexNode result = translator.convert(new MatchNoneQueryBuilder(), ctx);

        assertTrue(result instanceof RexLiteral);
        assertFalse(RexLiteral.booleanValue(result));
    }

    public void testReportsCorrectQueryType() {
        MatchNoneQueryTranslator translator = new MatchNoneQueryTranslator();
        assertEquals(MatchNoneQueryBuilder.class, translator.getQueryType());
    }
}
