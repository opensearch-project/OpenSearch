/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.spi;

import org.apache.calcite.rel.RelNode;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.security.FieldValueTransformation;

import java.util.Map;

/**
 * How a get reads the row of its document when the read-access policy of the get restricts it, see
 * {@link DocumentRowReader#executeSingleRowWithPlan}.
 *
 * @param plan the logical plan, which reads the table of the index, constrains it to the row of the document and
 *     contains the document-level restrictions of the get
 * @param fieldValueTransformations the transformations, such as field masking, that must be applied to the values of
 *     the fields read by the plan, keyed by field name
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public record DocumentLookupPlan(RelNode plan, Map<String, FieldValueTransformation> fieldValueTransformations) {
    public DocumentLookupPlan {
        fieldValueTransformations = Map.copyOf(fieldValueTransformations);
    }
}
