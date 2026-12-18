/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.security;

import org.opensearch.common.annotation.ExperimentalApi;

import java.util.List;
import java.util.Objects;

/**
 * Describes a deterministic transformation that a payload-data reader must apply to a mapped
 * field before making its value available to query operators or returning it to a caller.
 *
 * <p>This class intentionally defines a narrower set of transformations the security plugin could configure.
 * This is to ensure that all consuming plugins can properly realize the requested transformations. If the security
 * plugin configuration requires a transformation that is not supported here, trying to retrieve the
 * FieldValueTransformationPolicy for the index will throw an OpenSearchSecurityException. In the future, the security
 * plugin might add more validation or narrow the options that can be used in its configuration.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public sealed interface FieldValueTransformation permits FieldValueTransformation.None, FieldValueTransformation.Hash,
    FieldValueTransformation.RegexReplace {

    /** A field with no value transformation. */
    enum None implements FieldValueTransformation {
        INSTANCE;

        @Override
        public boolean isPresent() {
            return false;
        }
    }

    static FieldValueTransformation none() {
        return None.INSTANCE;
    }

    /**
     * Returns true whether this descriptor transforms field values.
     * Returns false if no changes need to be applied to a field value.
     *
     */
    boolean isPresent();

    /** The deliberately small set of hash modes whose output is part of the masking contract. */
    enum HashAlgorithm {
        /** BLAKE2b-256 with the supplied bytes in the personalization parameter. */
        BLAKE2B_256_PERSONALIZED,
        /** BLAKE2b-256 with the supplied bytes in the salt parameter. */
        BLAKE2B_256_SALTED,
        /** SHA-256. The salt must be empty. */
        SHA_256,
        /** SHA-512. The salt must be empty. */
        SHA_512
    }

    /** Hashes the UTF-8 representation and returns lower-case hexadecimal text. */
    record Hash(HashAlgorithm algorithm, byte[] salt) implements FieldValueTransformation {
        public Hash {
            Objects.requireNonNull(algorithm, "algorithm");
            salt = salt.clone();
            if ((algorithm == HashAlgorithm.SHA_256 || algorithm == HashAlgorithm.SHA_512) && salt.length != 0) {
                throw new IllegalArgumentException("salt is only supported by BLAKE2b field-value transformations");
            }
            if (salt.length > 16
                && (algorithm == HashAlgorithm.BLAKE2B_256_PERSONALIZED || algorithm == HashAlgorithm.BLAKE2B_256_SALTED)) {
                throw new IllegalArgumentException("BLAKE2b salt or personalization must contain at most 16 bytes");
            }
        }

        @Override
        public byte[] salt() {
            return salt.clone();
        }

        @Override
        public boolean isPresent() {
            return true;
        }
    }

    /** Applies the supplied replacements in list order. */
    record RegexReplace(List<RegexReplacement> replacements) implements FieldValueTransformation {
        public RegexReplace {
            replacements = List.copyOf(replacements);
            if (replacements.isEmpty()) {
                throw new IllegalArgumentException("regex replacement list must not be empty");
            }
        }

        @Override
        public boolean isPresent() {
            return true;
        }
    }

    /**
     * One Java-style regular-expression replacement.
     *
     * <p>{@link #pattern()} and {@link #replacement()} use the {@link java.util.regex.Pattern} and
     * {@link java.util.regex.Matcher#replaceAll(String)} syntax and semantics, without flags.
     */
    record RegexReplacement(String pattern, String replacement) {
        public RegexReplacement {
            Objects.requireNonNull(pattern, "pattern");
            Objects.requireNonNull(replacement, "replacement");
        }
    }
}
