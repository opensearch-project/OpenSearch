/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.store;

import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.InputStreamStreamInput;
import org.opensearch.core.common.io.stream.OutputStreamStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;

import java.io.Closeable;
import java.io.IOException;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.Inflater;
import java.util.zip.InflaterInputStream;

/**
 * Names kept Deflate-compressed in memory, read back in the order added. Sorted metadata file names take about 11 bytes.
 *
 * @opensearch.internal
 */
final class CompressedNameList implements Closeable {

    // same level as DeflateCompressor
    private static final int COMPRESSION_LEVEL = 3;
    private static final int BUFFER_SIZE = 4096;

    private final BytesStreamOutput bytes = new BytesStreamOutput();
    private final Deflater deflater = new Deflater(COMPRESSION_LEVEL);
    private final DeflaterOutputStream deflaterStream = new DeflaterOutputStream(bytes, deflater, BUFFER_SIZE);
    private final OutputStreamStreamOutput output = new OutputStreamStreamOutput(deflaterStream);
    private int size;
    private boolean finished;

    void add(String name) throws IOException {
        assert finished == false : "cannot add after reading";
        output.writeString(name);
        size++;
    }

    int size() {
        return size;
    }

    /** Not counting the input the compressor still buffers. */
    long compressedSizeInBytes() {
        return bytes.size();
    }

    /** No name can be added afterwards. */
    Reader reader() throws IOException {
        if (finished == false) {
            deflaterStream.finish();
            finished = true;
        }
        return new Reader();
    }

    @Override
    public void close() {
        deflater.end();
        bytes.close();
    }

    /** Reads the names in order. */
    final class Reader implements Closeable {
        private final Inflater inflater = new Inflater();
        private final StreamInput input;
        private int read;

        private Reader() throws IOException {
            try {
                input = new InputStreamStreamInput(new InflaterInputStream(bytes.bytes().streamInput(), inflater, BUFFER_SIZE));
            } catch (IOException | RuntimeException e) {
                inflater.end();
                throw e;
            }
        }

        /** @return the next name, or null after the last one */
        String next() throws IOException {
            if (read == size) {
                return null;
            }
            read++;
            return input.readString();
        }

        @Override
        public void close() {
            inflater.end();
        }
    }
}
