/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.datafusion;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.be.datafusion.nativelib.NativeBridge;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.security.FieldValueTransformation;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.Map;

/**
 * Encodes locally resolved field transformations for the in-process Java-to-Rust FFM boundary.
 * This is not an OpenSearch transport wire format and the encoded bytes are not sent between
 * nodes. {@link ShardScanInstructionHandler}, {@link ShardScanWithDelegationHandler}, and the
 * fetch-by-row-ID path in {@link DataFusionAnalyticsBackendPlugin} pass the result to
 * {@link NativeBridge} through {@code createSessionContext},
 * {@code createSessionContextForIndexedExecution}, or {@code fetchByRowIds}; Rust consumes all
 * three in {@code masking::decode}.
 *
 * <p>All counts and lengths are 32-bit big-endian values. Strings contain a byte length followed
 * by UTF-8 bytes, while byte arrays contain a byte length followed by raw bytes. The complete
 * format is:
 * <pre>
 * transformations := entry_count:u32 entry[entry_count]
 * entry           := field_name:string kind:u8 payload
 * hash payload    := algorithm:u8 salt:bytes
 * regex payload   := replacement_count:u32 (canonical_pattern:string canonical_replacement:string)[replacement_count]
 * string          := byte_length:u32 utf8_bytes[byte_length]
 * bytes           := byte_length:u32 raw_bytes[byte_length]
 * </pre>
 * Kind {@code 1} selects the hash payload and kind {@code 2} the regex payload. Regex replacements are
 * sent in the canonical form of {@link PortableRegex}, never as the configured Java pattern, so that Rust
 * does not interpret Java syntax with its own regex dialect. Hash algorithms
 * {@code 0} through {@code 3} denote BLAKE2b-256 personalized, BLAKE2b-256 salted, SHA-256, and
 * SHA-512 respectively. Entries are sorted by field name to make the encoding deterministic.
 * Because both sides run in the same plugin installation, this private format has no transport
 * version.
 */
final class FieldMaskingFfmCodec {

    private static final Logger LOGGER = LogManager.getLogger(FieldMaskingFfmCodec.class);

    private static final int HASH = 1;
    private static final int REGEX_REPLACE = 2;

    private FieldMaskingFfmCodec() {}

    /**
     * Encodes {@code transformations}.
     *
     * @throws OpenSearchStatusException with {@link RestStatus#FORBIDDEN} if a regex replacement is outside the subset
     *     supported by {@link PortableRegex}
     */
    static byte[] encode(Map<String, FieldValueTransformation> transformations) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeInt(transformations.size());
            for (Map.Entry<String, FieldValueTransformation> entry : transformations.entrySet()
                .stream()
                .sorted(Map.Entry.comparingByKey(Comparator.naturalOrder()))
                .toList()) {
                writeString(out, entry.getKey());
                switch (entry.getValue()) {
                    case FieldValueTransformation.Hash hash -> {
                        out.writeByte(HASH);
                        out.writeByte(hashTag(hash.algorithm()));
                        byte[] salt = hash.salt();
                        out.writeInt(salt.length);
                        out.write(salt);
                    }
                    case FieldValueTransformation.RegexReplace regex -> {
                        out.writeByte(REGEX_REPLACE);
                        out.writeInt(regex.replacements().size());
                        for (FieldValueTransformation.RegexReplacement replacement : regex.replacements()) {
                            String canonicalPattern;
                            String canonicalReplacement;
                            try {
                                PortableRegex.ParsedPattern pattern = PortableRegex.parsePattern(replacement.pattern());
                                canonicalPattern = pattern.canonicalPattern();
                                canonicalReplacement = PortableRegex.canonicalReplacement(
                                    replacement.replacement(),
                                    pattern.captureCount()
                                );
                            } catch (IllegalArgumentException e) {
                                // The exception contains the pattern, a detail of the read-access policy, which the user
                                // must not see. Therefore, it is only logged and not passed on as cause.
                                LOGGER.warn("Cannot apply the field masking of field [" + entry.getKey() + "]", e);
                                throw new OpenSearchStatusException(
                                    "The field masking of the read access policy cannot be applied by the analytics engine",
                                    RestStatus.FORBIDDEN
                                );
                            }
                            writeString(out, canonicalPattern);
                            writeString(out, canonicalReplacement);
                        }
                    }
                    case FieldValueTransformation.None none -> throw new IllegalArgumentException(
                        "None transformations must not be encoded"
                    );
                }
            }
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("failed to encode field value transformations", e);
        }
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static int hashTag(FieldValueTransformation.HashAlgorithm algorithm) {
        return switch (algorithm) {
            case BLAKE2B_256_PERSONALIZED -> 0;
            case BLAKE2B_256_SALTED -> 1;
            case SHA_256 -> 2;
            case SHA_512 -> 3;
        };
    }
}
