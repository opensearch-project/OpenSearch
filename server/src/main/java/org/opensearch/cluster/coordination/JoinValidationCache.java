/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.cluster.coordination;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.Version;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.ClusterState;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.AbstractRunnable;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.threadpool.ThreadPool;

import java.io.Closeable;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;

/** Shares expensive join validation serializations without blocking coordination or transport threads. */
final class JoinValidationCache implements Closeable {
    private static final Logger logger = LogManager.getLogger(JoinValidationCache.class);
    private final Object mutex = new Object();
    private final Map<Key, List<ActionListener<BytesReference>>> pending = new HashMap<>();
    private final LinkedHashMap<Key, BytesReference> cache = new LinkedHashMap<>(4, 0.75f, true);
    private final Executor executor;
    private final ThreadContext threadContext;
    private final LongSupplier currentTerm;
    private final Serializer serializer;
    private final int maxPendingRequests;
    private final int maxPendingSerializations;
    private final int maxEntries;
    private final long maxBytes;
    // Guarded by mutex: total listeners in pending. pending.size() counts distinct serialization tasks.
    private int pendingRequests;
    private long cachedBytes;
    private boolean closed;

    JoinValidationCache(Settings settings, ThreadPool threadPool, LongSupplier currentTerm) {
        this(
            settings,
            threadPool.executor(ThreadPool.Names.JOIN_VALIDATION),
            threadPool.getThreadContext(),
            currentTerm,
            (state, version) -> CompressedStreamUtils.createCompressedStream(version, state::writeTo)
        );
    }

    JoinValidationCache(
        Settings settings,
        Executor executor,
        ThreadContext threadContext,
        LongSupplier currentTerm,
        Serializer serializer
    ) {
        this.executor = executor;
        this.threadContext = threadContext;
        this.currentTerm = currentTerm;
        this.serializer = serializer;
        maxPendingRequests = JoinHelper.JOIN_VALIDATION_MAX_PENDING_REQUESTS_SETTING.get(settings);
        maxPendingSerializations = JoinHelper.JOIN_VALIDATION_MAX_PENDING_SERIALIZATIONS_SETTING.get(settings);
        maxEntries = JoinHelper.JOIN_VALIDATION_CACHE_ENTRIES_SETTING.get(settings);
        maxBytes = JoinHelper.JOIN_VALIDATION_CACHE_SIZE_SETTING.get(settings).getBytes();
    }

    void get(ClusterState state, Version version, ActionListener<BytesReference> listener) {
        final Key key = new Key(Objects.requireNonNull(state), version, currentTerm.getAsLong());
        final ActionListener<BytesReference> once = ActionListener.notifyOnce(listener);
        final ActionListener<BytesReference> completion = ContextPreservingActionListener.wrapPreservingContext(
            ActionListener.wrap(bytes -> {
                ensureCurrentTerm(key);
                once.onResponse(bytes);
            }, once::onFailure),
            threadContext
        );
        BytesReference cached = null;
        Exception rejection = null;
        List<ActionListener<BytesReference>> newListeners = null;
        synchronized (mutex) {
            if (closed) {
                rejection = new OpenSearchRejectedExecutionException("join validation is closed", true);
            } else {
                cached = cache.get(key);
                if (cached == null) {
                    final List<ActionListener<BytesReference>> listeners = pending.get(key);
                    if (pendingRequests >= maxPendingRequests) {
                        // Sharing bytes still retains a listener and its request context until serialization completes.
                        rejection = new OpenSearchRejectedExecutionException("too many pending join validation requests");
                    } else if (listeners != null) {
                        // Sharing an existing task only consumes a listener slot, not a serialization slot.
                        listeners.add(completion);
                        pendingRequests++;
                    } else if (pending.size() >= maxPendingSerializations) {
                        rejection = new OpenSearchRejectedExecutionException("too many pending join validation serializations");
                    } else {
                        final List<ActionListener<BytesReference>> created = new ArrayList<>();
                        created.add(completion);
                        pending.put(key, created);
                        newListeners = created;
                        pendingRequests++;
                    }
                }
            }
        }
        // Never run callbacks, send transport requests, or serialize while holding the cache mutex.
        if (rejection != null) {
            completion.onFailure(rejection);
        } else if (cached != null) {
            completion.onResponse(cached);
        } else if (newListeners != null) {
            final List<ActionListener<BytesReference>> expectedListeners = newListeners;
            try {
                executor.execute(new AbstractRunnable() {
                    @Override
                    protected void doRun() throws IOException {
                        synchronized (mutex) {
                            if (closed) {
                                return; // close() has already failed all listeners.
                            }
                        }
                        ensureCurrentTerm(key);
                        final long start = System.nanoTime();
                        final BytesReference bytes = serializer.serialize(state, version);
                        ensureCurrentTerm(key);
                        logger.debug(
                            "serialized join validation [election_term={}, state_version={}, wire_version={}] to [{}] bytes in [{}] ms",
                            key.term,
                            state.version(),
                            version,
                            bytes.length(),
                            (System.nanoTime() - start) / 1_000_000
                        );
                        complete(key, expectedListeners, bytes, null);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        complete(key, expectedListeners, null, e);
                    }
                });
            } catch (Exception e) {
                // Also handle executors that throw instead of invoking AbstractRunnable.onRejection().
                complete(key, expectedListeners, null, e);
            }
        }
    }

    private void ensureCurrentTerm(Key key) {
        if (key.term != currentTerm.getAsLong()) {
            throw new CoordinationStateRejectedException("term changed while preparing join validation");
        }
    }

    private void complete(Key key, List<ActionListener<BytesReference>> expectedListeners, BytesReference bytes, Exception failure) {
        final List<ActionListener<BytesReference>> listeners;
        synchronized (mutex) {
            if (pending.get(key) != expectedListeners) {
                return; // Node closed, or this task was already completed/rejected.
            }
            listeners = pending.remove(key);
            pendingRequests -= listeners.size();
            if (failure == null && maxEntries > 0 && bytes.length() <= maxBytes) {
                final Iterator<Map.Entry<Key, BytesReference>> iterator = cache.entrySet().iterator();
                while (iterator.hasNext() && (cache.size() >= maxEntries || cachedBytes > maxBytes - bytes.length())) {
                    cachedBytes -= iterator.next().getValue().length();
                    iterator.remove();
                }
                cache.put(key, bytes);
                cachedBytes += bytes.length();
            }
        }
        if (failure == null) {
            ActionListener.onResponse(listeners, bytes);
        } else {
            ActionListener.onFailure(listeners, failure);
        }
    }

    @Override
    public void close() {
        final List<ActionListener<BytesReference>> listeners = new ArrayList<>();
        synchronized (mutex) {
            closed = true;
            pending.values().forEach(listeners::addAll);
            pending.clear();
            pendingRequests = 0;
            cache.clear();
            cachedBytes = 0;
        }
        ActionListener.onFailure(listeners, new OpenSearchRejectedExecutionException("join validation is closed", true));
    }

    @FunctionalInterface
    interface Serializer {
        BytesReference serialize(ClusterState state, Version version) throws IOException;
    }

    /**
     * Use immutable object identity: speculative states may share a version and even a state UUID. Weak references
     * keep a completed bytes cache from retaining a whole obsolete routing/metadata graph. Pending tasks hold their
     * state strongly until serialization completes. Protocol versions and election terms must not share entries.
     */
    private static final class Key extends WeakReference<ClusterState> {
        private final Version version;
        private final long term;
        private final int hash;

        Key(ClusterState state, Version version, long term) {
            super(state);
            this.version = version;
            this.term = term;
            hash = Objects.hash(System.identityHashCode(state), version, term);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (other instanceof Key == false) {
                return false;
            }
            final Key key = (Key) other;
            final ClusterState state = get();
            return state != null && state == key.get() && term == key.term && version.equals(key.version);
        }
    }
}
