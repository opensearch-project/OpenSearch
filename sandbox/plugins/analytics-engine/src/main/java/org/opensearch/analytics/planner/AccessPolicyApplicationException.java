/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.planner;

/**
 * Thrown when a read-access policy cannot be applied to a plan. The message and the cause can contain details of the
 * policy, such as its rules or field names. Callers must therefore not pass this exception on to the user; they should
 * log it and fail the request with a generic error without this exception as cause.
 */
public class AccessPolicyApplicationException extends Exception {

    public AccessPolicyApplicationException(String message) {
        super(message);
    }

    public AccessPolicyApplicationException(String message, Throwable cause) {
        super(message, cause);
    }
}
