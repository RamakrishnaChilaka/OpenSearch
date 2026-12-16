/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.demotion;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.apache.lucene.store.IndexInput;
import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.storage.indexinput.SwitchableIndexInput;
import org.opensearch.storage.utils.DirectoryUtils;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * Node-scoped scheduler for full-file demotion under file-cache pressure.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class FileCacheDemotionController extends AbstractLifecycleComponent {
    private static final Logger logger = LogManager.getLogger(FileCacheDemotionController.class);
    private static final int MAX_CANDIDATES_SCANNED_PER_SWEEP = 64;
    private static final int MAX_SWITCHES_PER_SWEEP = 16;
    private static final TimeValue POLL_INTERVAL = TimeValue.timeValueSeconds(60);
    private static final String TIM_SWITCHABLE_SUFFIX = ".tim" + DirectoryUtils.SWITCHABLE_PREFIX;

    private final FileCache fileCache;
    private final ThreadPool threadPool;
    private final FullFileDemotionSettings settings;
    private final ConcurrentMap<Path, Candidate> candidates = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<CandidateToken> rotation = new ConcurrentLinkedQueue<>();
    private final AtomicLong nextGeneration = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean rescanRequested = new AtomicBoolean();
    private final Object pollerMutex = new Object();
    private boolean pollingEnabled;
    private volatile Scheduler.Cancellable poller;
    private volatile FullFileDemotionSettings.Snapshot pressuredSnapshot;

    public FileCacheDemotionController(FileCache fileCache, ThreadPool threadPool, FullFileDemotionSettings settings) {
        this.fileCache = Objects.requireNonNull(fileCache);
        this.threadPool = Objects.requireNonNull(threadPool);
        this.settings = Objects.requireNonNull(settings);
        settings.setUpdateListener(this::onSettingsChanged);
    }

    @Override
    protected void doStart() {
        setPollingEnabled(true);
    }

    @Override
    protected void doStop() {
        setPollingEnabled(false);
    }

    public boolean isPressureDemotionActive() {
        return lifecycle.started() && settings.snapshot().mode() == FullFileDemotionSettings.Mode.PRESSURE;
    }

    public Registration register(
        Path switchablePath,
        CachedIndexInput expectedCachedInput,
        BooleanSupplier mergeInProgress,
        Runnable onReleased
    ) throws IOException {
        if (lifecycle.started() == false) {
            throw new IllegalStateException("Full-file demotion controller is not active");
        }
        IndexInput indexInput = expectedCachedInput.getIndexInput();
        if (indexInput instanceof SwitchableIndexInput == false) {
            throw new IllegalArgumentException("Demotion candidate must wrap a SwitchableIndexInput");
        }
        SwitchableIndexInput switchableInput = (SwitchableIndexInput) indexInput;
        Candidate candidate = new Candidate(
            Objects.requireNonNull(switchablePath),
            Objects.requireNonNull(expectedCachedInput),
            switchableInput,
            Objects.requireNonNull(mergeInProgress),
            Objects.requireNonNull(onReleased),
            nextGeneration.incrementAndGet(),
            switchableInput.length()
        );
        if (candidates.putIfAbsent(switchablePath, candidate) != null) {
            throw new IllegalStateException("Full-file demotion candidate already exists for [" + switchablePath + "]");
        }
        enqueueCandidate(candidate);
        return new Registration(candidate);
    }

    private void onSettingsChanged() {
        logger.info("Full-file demotion settings changed to [{}]", settings.snapshot());
        updatePoller();
        requestEvaluation();
    }

    private void setPollingEnabled(boolean enabled) {
        synchronized (pollerMutex) {
            pollingEnabled = enabled;
            updatePollerLocked();
        }
    }

    private void updatePoller() {
        synchronized (pollerMutex) {
            updatePollerLocked();
        }
    }

    private void updatePollerLocked() {
        if (candidates.isEmpty() && rotation.isEmpty()) {
            pressuredSnapshot = null;
        }
        boolean shouldPoll = pollingEnabled && (candidates.isEmpty() == false || rotation.isEmpty() == false);
        if (shouldPoll && (poller == null || poller.isCancelled())) {
            try {
                poller = threadPool.scheduleWithFixedDelay(this::requestEvaluation, POLL_INTERVAL, ThreadPool.Names.SAME);
            } catch (RuntimeException e) {
                poller = null;
                logger.debug("Full-file demotion polling was rejected", e);
            }
        } else if (shouldPoll == false && poller != null) {
            Scheduler.Cancellable current = poller;
            poller = null;
            current.cancel();
        }
    }

    private void enqueueCandidate(Candidate candidate) {
        if (candidate.released == false && candidates.get(candidate.switchablePath) == candidate) {
            rotation.offer(candidate.token);
        }
    }

    public void requestEvaluation() {
        if (lifecycle.started() == false) {
            return;
        }
        if (candidates.isEmpty() && rotation.isEmpty()) {
            pressuredSnapshot = null;
            updatePoller();
            return;
        }
        rescanRequested.set(true);
        if (running.compareAndSet(false, true)) {
            try {
                threadPool.executor(ThreadPool.Names.GENERIC).execute(this::runEvaluations);
            } catch (RuntimeException e) {
                running.set(false);
                logger.debug("Full-file demotion evaluation was rejected", e);
            }
        }
    }

    private void runEvaluations() {
        try {
            do {
                rescanRequested.set(false);
                sweep();
            } while (lifecycle.started() && rescanRequested.get());
        } catch (RuntimeException e) {
            logger.warn("Full-file demotion evaluation failed", e);
        } finally {
            running.set(false);
            updatePoller();
            if (lifecycle.started() && rescanRequested.get()) {
                requestEvaluation();
            }
        }
    }

    private void sweep() {
        FullFileDemotionSettings.Snapshot settingsSnapshot = settings.snapshot();
        final boolean draining = settingsSnapshot.mode() != FullFileDemotionSettings.Mode.PRESSURE;
        List<Candidate> window = nextCandidateWindow();
        long usage = fileCache.usage();
        long targetBytes = thresholdBytes(settingsSnapshot.target());
        if (draining) {
            pressuredSnapshot = null;
        } else {
            // Identity, not equality: only the snapshot object this sweep validated may skip the trigger.
            if (pressuredSnapshot != settingsSnapshot && usage < thresholdBytes(settingsSnapshot.trigger())) {
                return;
            }
            pressuredSnapshot = settingsSnapshot;
            if (usage <= targetBytes) {
                pressuredSnapshot = null;
                return;
            }
        }

        // TIM files have the lowest priority in pressure mode, but remain eligible as fallback.
        window.sort(
            Comparator.comparing((Candidate candidate) -> draining == false && candidate.timFile)
                .thenComparing(Comparator.comparingLong((Candidate candidate) -> candidate.lengthBytes).reversed())
                .thenComparing(candidate -> candidate.switchablePath.toString())
        );

        boolean progressed = false;
        int completed = 0;
        for (Candidate candidate : window) {
            if (lifecycle.started() == false || completed >= MAX_SWITCHES_PER_SWEEP) {
                break;
            }
            if (candidate.active == false || candidate.released || candidates.get(candidate.switchablePath) != candidate) {
                continue;
            }
            if (candidate.isMergeInProgress()) {
                continue;
            }
            if (candidate.operationLock.tryLock() == false) {
                continue;
            }
            try {
                if (candidate.active == false || candidate.released || candidates.get(candidate.switchablePath) != candidate) {
                    continue;
                }
                SwitchOutcome outcome = trySwitch(candidate);
                if (outcome == SwitchOutcome.RETRY) {
                    continue;
                }
                completed++;
                if (outcome == SwitchOutcome.RECLAIMED) {
                    progressed = true;
                    usage = fileCache.usage();
                    if (draining == false && usage <= targetBytes) {
                        pressuredSnapshot = null;
                        break;
                    }
                }
            } finally {
                candidate.operationLock.unlock();
            }
        }

        if (candidates.isEmpty()) {
            pressuredSnapshot = null;
        } else if (draining == false && usage <= targetBytes) {
            pressuredSnapshot = null;
        } else if (progressed && candidates.isEmpty() == false) {
            rescanRequested.set(true);
        }
    }

    private List<Candidate> nextCandidateWindow() {
        List<Candidate> window = new ArrayList<>(MAX_CANDIDATES_SCANNED_PER_SWEEP);
        Set<CandidateToken> seen = new HashSet<>();
        boolean staleTokenDiscarded = false;
        for (int scanned = 0; scanned < MAX_CANDIDATES_SCANNED_PER_SWEEP; scanned++) {
            CandidateToken token = rotation.poll();
            if (token == null) {
                break;
            }
            if (seen.add(token) == false) {
                rotation.offer(token);
                break;
            }
            Candidate candidate = candidates.get(token.path());
            if (candidate == null || candidate.released || candidate.token.equals(token) == false) {
                staleTokenDiscarded = true;
                continue;
            }
            rotation.offer(token);
            window.add(candidate);
        }
        if (staleTokenDiscarded && rotation.isEmpty() == false) {
            rescanRequested.set(true);
        }
        return window;
    }

    private SwitchOutcome trySwitch(Candidate candidate) {
        CachedIndexInput current = fileCache.getIfPresentAndIncRef(candidate.switchablePath);
        if (current == null) {
            release(candidate);
            return SwitchOutcome.RELEASED;
        }
        try {
            if (current != candidate.expectedCachedInput || current.getIndexInput() != candidate.switchableInput) {
                release(candidate);
                return SwitchOutcome.RELEASED;
            }
            try {
                candidate.switchableInput.switchToRemote();
            } catch (IOException | IllegalStateException e) {
                logRetry(candidate, "Failed to demote full file", e);
                return SwitchOutcome.RETRY;
            }
            if (candidate.switchableInput.hasCompletedSwitchToRemote()) {
                release(candidate);
                return SwitchOutcome.RECLAIMED;
            }
            return SwitchOutcome.RETRY;
        } catch (IOException | RuntimeException e) {
            logRetry(candidate, "Failed to evaluate demotion candidate", e);
            return SwitchOutcome.RETRY;
        } finally {
            fileCache.decRef(candidate.switchablePath);
        }
    }

    private void logRetry(Candidate candidate, String message, Exception failure) {
        candidate.consecutiveFailures++;
        if (candidate.consecutiveFailures == 1) {
            logger.warn(() -> new ParameterizedMessage(message + " [{}]", candidate.switchablePath), failure);
        } else {
            logger.debug(() -> new ParameterizedMessage(message + " [{}]", candidate.switchablePath), failure);
        }
    }

    private long thresholdBytes(double ratio) {
        double bytes = fileCache.capacity() * ratio;
        return bytes >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) Math.ceil(bytes);
    }

    private void release(Candidate candidate) {
        if (candidate.released == false) {
            candidate.released = true;
            candidates.remove(candidate.switchablePath, candidate);
            candidate.switchableInput.releaseSwitchableCreationReference();
            try {
                candidate.onReleased.run();
            } catch (RuntimeException e) {
                logger.warn(
                    () -> new ParameterizedMessage("Failed to release demotion registration for [{}]", candidate.switchablePath),
                    e
                );
            }
        }
        updatePoller();
    }

    private void closeCandidate(Candidate candidate) {
        candidate.operationLock.lock();
        try {
            release(candidate);
        } finally {
            candidate.operationLock.unlock();
        }
    }

    @Override
    protected void doClose() {
        settings.setUpdateListener(null);
        for (Candidate candidate : new ArrayList<>(candidates.values())) {
            closeCandidate(candidate);
        }
        rotation.clear();
    }

    /**
     * Owns a full-file demotion candidate until it is switched or explicitly released.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public final class Registration implements AutoCloseable {
        private final Candidate candidate;

        private Registration(Candidate candidate) {
            this.candidate = candidate;
        }

        /**
         * Makes the candidate eligible for controller evaluation.
         */
        public void activate() {
            candidate.operationLock.lock();
            try {
                if (candidate.released == false && candidate.active == false) {
                    candidate.active = true;
                }
            } finally {
                candidate.operationLock.unlock();
            }
            updatePoller();
            requestEvaluation();
        }

        @Override
        public void close() {
            closeCandidate(candidate);
        }
    }

    private static final class Candidate {
        private final Path switchablePath;
        private final CachedIndexInput expectedCachedInput;
        private final SwitchableIndexInput switchableInput;
        private final BooleanSupplier mergeInProgress;
        private final Runnable onReleased;
        private final long lengthBytes;
        private final boolean timFile;
        private final CandidateToken token;
        private final ReentrantLock operationLock = new ReentrantLock();
        private int consecutiveFailures;
        private volatile boolean active;
        private volatile boolean released;

        private Candidate(
            Path switchablePath,
            CachedIndexInput expectedCachedInput,
            SwitchableIndexInput switchableInput,
            BooleanSupplier mergeInProgress,
            Runnable onReleased,
            long generation,
            long lengthBytes
        ) {
            this.switchablePath = switchablePath;
            this.expectedCachedInput = expectedCachedInput;
            this.switchableInput = switchableInput;
            this.mergeInProgress = mergeInProgress;
            this.onReleased = onReleased;
            this.lengthBytes = lengthBytes;
            Path fileName = switchablePath.getFileName();
            this.timFile = fileName != null && fileName.toString().endsWith(TIM_SWITCHABLE_SUFFIX);
            this.token = new CandidateToken(switchablePath, generation);
        }

        private boolean isMergeInProgress() {
            try {
                return mergeInProgress.getAsBoolean();
            } catch (RuntimeException e) {
                logger.warn(
                    () -> new ParameterizedMessage("Failed to check active merge state for [{}]; skipping demotion", switchablePath),
                    e
                );
                return true;
            }
        }

    }

    private record CandidateToken(Path path, long generation) {
    }

    private enum SwitchOutcome {
        RECLAIMED,
        RELEASED,
        RETRY
    }
}
