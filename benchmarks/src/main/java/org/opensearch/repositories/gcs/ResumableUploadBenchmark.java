/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.repositories.gcs;

import org.opensearch.common.lucene.store.ByteArrayIndexInput;
import org.opensearch.common.lucene.store.InputStreamIndexInput;
import org.opensearch.common.settings.SecureSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.settings.SecureString;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Compares the SDK write channel ({@code sdk}) with the streaming upload ({@code streaming}) for one
 * {@link GoogleCloudStorageBlobStore#writeBlob}. {@code chunkSize} only applies to {@code streaming}. Each trial writes under
 * {@code <bench.gcs.base_path>/<trial>/} and deletes it at the end.
 * <p>
 * System properties of the java command, which JMH passes to the forks:
 * <ul>
 * <li>{@code bench.gcs.bucket}</li>
 * <li>{@code bench.gcs.credentials}</li>
 * <li>{@code bench.gcs.endpoint}</li>
 * <li>{@code bench.gcs.base_path}</li>
 * <li>{@code bench.gcs.blob_names}</li>
 * </ul>
 *
 * <pre>
 * ./gradlew -p benchmarks installDist
 * cd benchmarks/build/install
 * java -Dbench.gcs.bucket=BUCKET -Dbench.gcs.credentials=key.json
 *     -Dlog4j2.loggerContextFactory=org.apache.logging.log4j.simple.SimpleLoggerContextFactory
 *     -cp 'benchmarks/lib/*' org.openjdk.jmh.Main ResumableUploadBenchmark -prof gc
 * </pre>
 *
 * To run locally, start the repository-gcs test fixture and generate a key for it:
 * <pre>
 * ./gradlew :test:fixtures:gcs-fixture:preProcessFixture
 * cd test/fixtures/gcs-fixture
 * docker build -t gcs-fixture --build-arg port=80 --build-arg bucket=bucket --build-arg token=o/oauth2/token .
 * docker run --rm -p 8080:80 -v "$PWD/testfixtures_shared/shared:/fixture/shared" gcs-fixture
 *
 * jq -n --rawfile private_key &lt;(openssl genpkey -algorithm RSA) '{type: "service_account", client_id: "", client_email: "",
 *     private_key_id: "", $private_key, token_uri: "http://127.0.0.1:8080/o/oauth2/token"}' > key.json
 * </pre>
 * Then run with {@code -Dbench.gcs.bucket=bucket -Dbench.gcs.endpoint=http://127.0.0.1:8080 -Dbench.gcs.blob_names=1}. The
 * fixture keeps every blob name in memory.
 */
@Fork(value = 1, jvmArgsAppend = { "-Xms4g", "-Xmx4g", "-XX:+UseG1GC" })
@Warmup(iterations = 3, time = 5)
@Measurement(iterations = 5, time = 10)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
public class ResumableUploadBenchmark {

    private static final String CLIENT = "bench";
    private static final String BUCKET = "bench.gcs.bucket";
    private static final String CREDENTIALS = "bench.gcs.credentials";
    private static final String ENDPOINT = "bench.gcs.endpoint";
    private static final String BASE_PATH = "bench.gcs.base_path";
    private static final String BLOB_NAMES = "bench.gcs.blob_names";

    @Param({ "sdk", "streaming" })
    public String upload;

    @Param({ "104857600" })
    public int blobSize;

    @Param({ "16777216" })
    public int chunkSize;

    private final String prefix = System.getProperty(BASE_PATH, "jmh-resumable-upload") + "/" + UUID.randomUUID() + "/";
    private final int blobNames = Integer.getInteger(BLOB_NAMES, 32);
    private final AtomicInteger blobs = new AtomicInteger();
    private byte[] data;
    private GoogleCloudStorageBlobStore blobStore;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        data = new byte[blobSize];
        new Random(0).nextBytes(data);

        final String bucket = Objects.requireNonNull(System.getProperty(BUCKET), "set -D" + BUCKET);
        final String credentials = Objects.requireNonNull(System.getProperty(CREDENTIALS), "set -D" + CREDENTIALS);
        final Settings.Builder settings = Settings.builder()
            .setSecureSettings(
                new ServiceAccountSecureSettings(
                    GoogleCloudStorageClientSettings.CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(CLIENT).getKey(),
                    Files.readAllBytes(Path.of(credentials))
                )
            );
        final String endpoint = System.getProperty(ENDPOINT);
        if (endpoint != null) {
            settings.put(GoogleCloudStorageClientSettings.ENDPOINT_SETTING.getConcreteSettingForNamespace(CLIENT).getKey(), endpoint);
        }
        final GoogleCloudStorageService storageService = new GoogleCloudStorageService();
        storageService.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings.build()));
        blobStore = new GoogleCloudStorageBlobStore(bucket, CLIENT, "repo", storageService, 128 * 1024) {
            @Override
            boolean isStreamingResumableUploadEnabled() {
                return "streaming".equals(upload);
            }

            @Override
            int getResumableUploadChunkSize() {
                return chunkSize;
            }
        };
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        blobStore.deleteDirectory(prefix);
        blobStore.close();
    }

    @Benchmark
    public void writeBlob() throws IOException {
        try (InputStream stream = new InputStreamIndexInput(new ByteArrayIndexInput("bench", data), data.length)) {
            blobStore.writeBlob(prefix + "blob-" + blobs.incrementAndGet() % blobNames, stream, data.length, false);
        }
    }

    /**
     * Secure settings holding a service account key as the client's credentials file.
     */
    private record ServiceAccountSecureSettings(String setting, byte[] serviceAccount) implements SecureSettings {
        @Override
        public boolean isLoaded() {
            return true;
        }

        @Override
        public Set<String> getSettingNames() {
            return Set.of(setting);
        }

        @Override
        public SecureString getString(String name) {
            return null;
        }

        @Override
        public InputStream getFile(String name) {
            return new ByteArrayInputStream(serviceAccount);
        }

        @Override
        public byte[] getSHA256Digest(String name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }
}
