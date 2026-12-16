/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.demotion;

import org.apache.lucene.store.IndexInput;
import org.opensearch.common.SuppressForbidden;
import org.opensearch.common.lifecycle.Lifecycle;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.store.remote.filecache.CachedIndexInput;
import org.opensearch.index.store.remote.filecache.FileCache;
import org.opensearch.index.store.remote.utils.cache.SegmentedCache;
import org.opensearch.storage.indexinput.SwitchableIndexInput;
import org.opensearch.storage.utils.DirectoryUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class FileCacheDemotionControllerTests extends OpenSearchTestCase {

    public void testLifecycleTransitions() {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            assertEquals(Lifecycle.State.STARTED, context.controller.lifecycleState());
            assertTrue(context.controller.isPressureDemotionActive());

            context.controller.stop();
            assertEquals(Lifecycle.State.STOPPED, context.controller.lifecycleState());
            assertFalse(context.controller.isPressureDemotionActive());

            context.controller.start();
            assertEquals(Lifecycle.State.STARTED, context.controller.lifecycleState());
            assertTrue(context.controller.isPressureDemotionActive());

            context.controller.close();
            assertEquals(Lifecycle.State.CLOSED, context.controller.lifecycleState());
            assertFalse(context.controller.isPressureDemotionActive());
            expectThrows(IllegalStateException.class, context.controller::start);
        }
    }

    public void testPollWithoutCandidatesDoesNotSchedule() {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.controller.requestEvaluation();

            verify(context.threadPool, never()).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );
            assertNull(context.pollTask.get());
            assertTrue(context.queued.isEmpty());
        }
    }

    public void testPollerStartsAndStopsWithController() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("full", 50L);
            verify(context.threadPool).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );

            context.controller.stop();

            verify(context.poller).cancel();

            context.controller.start();

            verify(context.threadPool, times(2)).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );
        }
    }

    public void testPollerStopsAfterLastCandidateIsReleased() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("full", 50L);

            context.registrations.get(0).close();
            context.runPoll();
            context.runQueued();

            verify(context.poller).cancel();
        }
    }

    public void testPollerRearmsAfterLastCandidateIsReleased() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("first", 50L);
            context.registrations.get(0).close();
            context.runPoll();
            context.runQueued();

            context.addCandidate("second", 50L);

            verify(context.threadPool, times(2)).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );
        }
    }

    public void testPollerRearmsWhenScheduledTaskWasCancelled() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("first", 50L);
            when(context.poller.isCancelled()).thenReturn(true, false);

            context.addCandidate("second", 50L);

            verify(context.threadPool, times(2)).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );
        }
    }

    public void testExecutorRejectionResetsRunningAndPollRecovers() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.rejectNextExecution();
            TestCandidate candidate = context.addCandidate("full", 40L);
            context.putFiller("filler", 20L);

            assertTrue(context.queued.isEmpty());
            assertEquals(0, candidate.attempts.get());
            verify(context.executor).execute(any(Runnable.class));

            context.runPoll();
            context.runQueued();

            assertTrue(candidate.switched.get());
            assertEquals(1, candidate.attempts.get());
            verify(context.executor, times(2)).execute(any(Runnable.class));
        }
    }

    public void testPollerSchedulingRejectionRearmsAfterEvaluation() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.rejectNextPollSchedule();
            TestCandidate candidate = context.addCandidate("full", 40L);

            assertNull(context.pollTask.get());
            verify(context.threadPool).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );

            context.runQueued();

            assertNotNull(context.pollTask.get());
            assertFalse(candidate.switched.get());
            verify(context.threadPool, times(2)).scheduleWithFixedDelay(
                any(Runnable.class),
                eq(TimeValue.timeValueSeconds(60)),
                eq(ThreadPool.Names.SAME)
            );

            context.putFiller("filler", 20L);
            context.runPoll();
            context.runQueued();
            assertTrue(candidate.switched.get());
        }
    }

    public void testBelowTriggerRetainsFullFile() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 50L);
            context.putFiller("filler", 9L);
            context.runQueued();

            assertEquals(59L, context.fileCache.usage());
            assertFalse(candidate.switched.get());
        }
    }

    public void testTriggerBoundaryReclaimsToTarget() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            context.putFiller("filler", 20L);
            context.runQueued();

            assertTrue(candidate.switched.get());
            assertEquals(20L, context.fileCache.usage());
        }
    }

    public void testPressurePrefersNonTimAndPreservesSizeAndPathOrdering() throws Exception {
        try (TestContext context = newContext(1_000L, 0.50d, 0.0d)) {
            context.addCandidate("large.tim", 400L);
            context.addCandidate("b.tim", 100L);
            context.addCandidate("b.pos", 100L);
            context.addCandidate("medium.fdt", 200L);
            context.addCandidate("a.tim", 100L);
            context.addCandidate("a.doc", 100L);

            context.runQueued();

            assertEquals(List.of("medium.fdt", "a.doc", "b.pos", "large.tim", "a.tim", "b.tim"), context.demotionOrder);
            assertEquals(0L, context.fileCache.usage());
        }
    }

    public void testNonTimReclamationReachesTargetWithoutDemotingTim() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate tim = context.addCandidate("terms.tim", 50L);
            TestCandidate nonTim = context.addCandidate("stored.fdt", 30L);

            context.runQueued();

            assertEquals(List.of("stored.fdt"), context.demotionOrder);
            assertTrue(nonTim.switched.get());
            assertFalse(tim.switched.get());
            assertEquals(50L, context.fileCache.usage());
        }
    }

    public void testTimFallbackWhenNonTimReclamationIsInsufficient() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("terms.tim", 60L);
            context.addCandidate("stored.fdt", 10L);

            context.runQueued();

            assertEquals(List.of("stored.fdt", "terms.tim"), context.demotionOrder);
            assertEquals(0L, context.fileCache.usage());
        }
    }

    public void testTimFallbackWhenNonTimIsMerging() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate nonTim = context.addCandidate("stored.fdt", 30L, () -> true);
            TestCandidate tim = context.addCandidate("terms.tim", 60L);

            context.runQueued();

            assertEquals(List.of("terms.tim"), context.demotionOrder);
            assertEquals(0, nonTim.attempts.get());
            assertFalse(nonTim.switched.get());
            assertTrue(tim.switched.get());
            assertEquals(30L, context.fileCache.usage());
        }
    }

    public void testTimFallbackWhenNonTimNeedsRetry() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate nonTim = context.addCandidate("stored.fdt", 30L);
            nonTim.failNext.set(true);
            TestCandidate tim = context.addCandidate("terms.tim", 60L);

            context.runQueued();

            assertEquals(List.of("terms.tim"), context.demotionOrder);
            assertEquals(1, nonTim.attempts.get());
            assertFalse(nonTim.switched.get());
            assertTrue(tim.switched.get());
            assertEquals(30L, context.fileCache.usage());
        }
    }

    public void testOnlyTimCandidatesKeepLargestFirstOrdering() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate small = context.addCandidate("small.tim", 20L);
            TestCandidate large = context.addCandidate("large.tim", 50L);

            context.runQueued();

            assertEquals(List.of("large.tim"), context.demotionOrder);
            assertTrue(large.switched.get());
            assertFalse(small.switched.get());
            assertEquals(20L, context.fileCache.usage());
        }
    }

    public void testTimClassificationUsesExactLogicalExtension() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate tim = context.addCandidate("terms.tim", 50L);
            context.addCandidate("a.tip", 10L);
            context.addCandidate("b.tim_backup", 10L);
            context.addCandidate("c.cfs", 10L);
            context.addCandidate("tim-in-name.fdt", 10L);

            context.runQueued();

            assertEquals(List.of("a.tip", "b.tim_backup", "c.cfs", "tim-in-name.fdt"), context.demotionOrder);
            assertFalse(tim.switched.get());
            assertEquals(50L, context.fileCache.usage());
        }
    }

    public void testTimFallbackUsesLiveUsageAfterNonTimReclamation() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("terms.tim", 50L);
            TestCandidate nonTim = context.addCandidate("stored.fdt", 30L);
            doAnswer(invocation -> {
                nonTim.attempts.incrementAndGet();
                context.fileCache.remove(nonTim.fullPath);
                nonTim.switched.set(true);
                context.demotionOrder.add("stored.fdt");
                context.putFiller("concurrent-growth", 20L);
                return null;
            }).when(nonTim.switchableInput).switchToRemote();

            context.runQueued();

            assertEquals(List.of("stored.fdt", "terms.tim"), context.demotionOrder);
            assertEquals(20L, context.fileCache.usage());
        }
    }

    public void testTimPreferencePreservesWindowAndCompletionBounds() throws Exception {
        try (TestContext context = newContext(1_000L, 0.60d, 0.0d)) {
            for (int i = 0; i < 64; i++) {
                context.addCandidate("terms-" + i + ".tim", 10L);
            }
            context.addCandidate("outside-window.fdt", 100L);

            context.runQueued();

            assertEquals(65, context.demotionOrder.size());
            assertTrue(context.demotionOrder.subList(0, 16).stream().allMatch(name -> name.endsWith(".tim")));
            assertEquals("outside-window.fdt", context.demotionOrder.get(16));
            assertEquals(0L, context.fileCache.usage());
        }
    }

    public void testCompatibilityKeepsLargestFirstAndPressureRestoresTimPreference() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("terms.tim", 50L);
            context.addCandidate("stored.fdt", 30L);
            context.clusterSettings.applySettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY).build()
            );
            context.runQueued();
            assertEquals(List.of("terms.tim", "stored.fdt"), context.demotionOrder);

            context.clusterSettings.applySettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE).build()
            );
            TestCandidate tim = context.addCandidate("new-terms.tim", 50L);
            context.addCandidate("new-stored.fdt", 30L);
            context.runQueued();

            assertEquals(List.of("terms.tim", "stored.fdt", "new-stored.fdt"), context.demotionOrder);
            assertFalse(tim.switched.get());
            assertEquals(50L, context.fileCache.usage());
        }
    }

    public void testPressureReclaimsSmallCandidatesToTarget() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.10d)) {
            List<TestCandidate> candidates = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                candidates.add(context.addCandidate("small-" + i, 10L));
            }
            context.putFiller("filler", 10L);

            context.runQueued();

            assertTrue(candidates.stream().allMatch(candidate -> candidate.switched.get()));
            assertEquals(10L, context.fileCache.usage());
        }
    }

    public void testNewCandidateRequiresNewTriggerAfterCandidatesDrain() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate first = context.addCandidate("first", 10L);
            context.putFiller("filler", 55L);
            context.runQueued();
            assertTrue(first.switched.get());

            TestCandidate second = context.addCandidate("second", 4L);
            context.runQueued();
            assertEquals(59L, context.fileCache.usage());
            assertFalse(second.switched.get());
        }
    }

    public void testFailedCandidateRetriesOnLaterEvaluation() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            candidate.failNext.set(true);
            context.putFiller("filler", 20L);

            context.runQueued();
            assertFalse(candidate.switched.get());
            assertEquals(1, candidate.attempts.get());

            context.controller.requestEvaluation();
            context.runQueued();
            assertTrue(candidate.switched.get());
            assertEquals(2, candidate.attempts.get());
        }
    }

    public void testActiveMergeCandidateRetriesAfterMergeFinishes() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            AtomicBoolean mergeInProgress = new AtomicBoolean(true);
            TestCandidate candidate = context.addCandidate("full", 40L, mergeInProgress::get);
            context.putFiller("filler", 20L);

            context.runQueued();
            assertFalse(candidate.switched.get());
            assertEquals(0, candidate.attempts.get());

            mergeInProgress.set(false);
            context.controller.requestEvaluation();
            context.runQueued();

            assertTrue(candidate.switched.get());
            assertEquals(1, candidate.attempts.get());
        }
    }

    public void testCompatibilityControllerWithoutCandidatesRemainsIdle() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d, FullFileDemotionSettings.Mode.COMPATIBILITY)) {
            assertFalse(context.controller.isPressureDemotionActive());
            context.controller.requestEvaluation();
            assertTrue(context.queued.isEmpty());
            assertControllerIsQuiescent(context.controller);
        }
    }

    public void testCompatibilityFallbackDrainsBelowTriggerAcrossBatches() throws Exception {
        try (TestContext context = newContext(100L, 0.90d, 0.80d)) {
            List<TestCandidate> candidates = new ArrayList<>();
            for (int i = 0; i < 33; i++) {
                candidates.add(context.addCandidate("full-" + i, 1L));
            }
            context.runQueued();
            assertTrue(candidates.stream().noneMatch(candidate -> candidate.switched.get()));

            context.clusterSettings.applySettings(Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), "COMPATIBILITY").build());
            assertFalse(context.controller.isPressureDemotionActive());
            context.runQueued();
            assertTrue(candidates.stream().allMatch(candidate -> candidate.switched.get()));
            for (TestCandidate candidate : candidates) {
                assertEquals(1, candidate.attempts.get());
                assertEquals(1, candidate.releaseCallbacks.get());
                verify(candidate.switchableInput).releaseSwitchableCreationReference();
            }
            assertEquals(0L, context.fileCache.usage());

            context.runPoll();
            context.runQueued();
            assertControllerIsQuiescent(context.controller);
            context.clusterSettings.applySettings(Settings.EMPTY);
            assertTrue(context.controller.isPressureDemotionActive());
            TestCandidate resumed = context.addCandidate("after-return-to-pressure", 1L);
            context.runQueued();
            assertFalse(resumed.switched.get());
        }
    }

    public void testCompatibilityModeCandidateWaitsForActiveMerge() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.clusterSettings.applySettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY).build()
            );
            context.runQueued();
            AtomicBoolean mergeInProgress = new AtomicBoolean(true);
            TestCandidate candidate = context.addCandidate("full", 40L, mergeInProgress::get);
            context.runQueued();
            assertFalse(candidate.switched.get());
            assertEquals(0, candidate.attempts.get());

            mergeInProgress.set(false);
            context.controller.requestEvaluation();
            context.runQueued();
            assertTrue(candidate.switched.get());
        }
    }

    public void testFallbackDuringSwitchDrainsRemainingCandidates() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate first = context.addCandidate("first", 40L);
            TestCandidate second = context.addCandidate("second", 30L);
            doAnswer(invocation -> {
                first.attempts.incrementAndGet();
                context.fileCache.remove(first.fullPath);
                first.switched.set(true);
                context.clusterSettings.applySettings(
                    Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), "COMPATIBILITY").build()
                );
                return null;
            }).when(first.switchableInput).switchToRemote();

            context.runQueued();

            assertFalse(context.controller.isPressureDemotionActive());
            assertTrue(first.switched.get());
            assertTrue(second.switched.get());
            assertEquals(1, first.releaseCallbacks.get());
            assertEquals(1, second.releaseCallbacks.get());
            assertEquals(0L, context.fileCache.usage());
        }
    }

    public void testCompatibilityDrainRetriesAndPreservesMergeGuard() throws Exception {
        try (TestContext context = newContext(100L, 0.90d, 0.80d)) {
            TestCandidate retry = context.addCandidate("retry", 30L);
            retry.failNext.set(true);
            AtomicBoolean merging = new AtomicBoolean(true);
            TestCandidate merge = context.addCandidate("merge", 20L, merging::get);
            context.runQueued();
            context.clusterSettings.applySettings(Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), "COMPATIBILITY").build());
            context.runQueued();
            assertFalse(retry.switched.get());
            assertFalse(merge.switched.get());
            assertEquals(1, retry.attempts.get());
            assertEquals(0, merge.attempts.get());

            merging.set(false);
            context.runPoll();
            context.runQueued();

            assertTrue(retry.switched.get());
            assertTrue(merge.switched.get());
            assertEquals(2, retry.attempts.get());
            assertEquals(1, merge.attempts.get());
            assertEquals(1, retry.releaseCallbacks.get());
            assertEquals(1, merge.releaseCallbacks.get());
        }
    }

    public void testMergeStateCheckFailureSkipsCandidate() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            AtomicBoolean failMergeCheck = new AtomicBoolean(true);
            TestCandidate candidate = context.addCandidate("full", 40L, () -> {
                if (failMergeCheck.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated merge-state failure");
                }
                return false;
            });
            context.putFiller("filler", 20L);

            context.runQueued();
            assertFalse(candidate.switched.get());
            assertEquals(0, candidate.attempts.get());

            context.controller.requestEvaluation();
            context.runQueued();
            assertTrue(candidate.switched.get());
        }
    }

    public void testActiveMergeStateIsIsolatedPerCandidate() throws Exception {
        try (TestContext context = newContext(100L, 0.90d, 0.40d)) {
            AtomicBoolean firstMergeInProgress = new AtomicBoolean(true);
            TestCandidate first = context.addCandidate("first", 30L, firstMergeInProgress::get);
            TestCandidate second = context.addCandidate("second", 30L, () -> false);
            context.putFiller("filler", 40L);

            context.runQueued();
            assertFalse(first.switched.get());
            assertTrue(second.switched.get());

            firstMergeInProgress.set(false);
            context.controller.requestEvaluation();
            context.runQueued();
            assertTrue(first.switched.get());
        }
    }

    public void testStaleSwitchableIdentityIsSkipped() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            CachedIndexInput replacement = new TargetCachedIndexInput(mock(SwitchableIndexInput.class));
            context.fileCache.put(candidate.switchablePath, replacement);
            context.putFiller("filler", 20L);
            context.runQueued();

            assertFalse(candidate.switched.get());
            assertEquals(1, (int) context.fileCache.getRef(candidate.switchablePath));
            assertSame(replacement, context.fileCache.get(candidate.switchablePath));
            context.fileCache.decRef(candidate.switchablePath);
        }
    }

    public void testConcurrentRequestsCoalesce() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            context.addCandidate("full", 40L);
            context.putFiller("filler", 20L);
            for (int i = 0; i < 20; i++) {
                context.controller.requestEvaluation();
            }
            assertEquals(1, context.queued.size());
        }
    }

    public void testCloseWaitsForInFlightSwitchAndReleasesOnce() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            context.putFiller("filler", 20L);
            CountDownLatch switchStarted = new CountDownLatch(1);
            CountDownLatch finishSwitch = new CountDownLatch(1);
            doAnswer(invocation -> {
                candidate.attempts.incrementAndGet();
                switchStarted.countDown();
                try {
                    if (finishSwitch.await(30, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("Timed out waiting to finish the switch");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while switching", e);
                }
                context.fileCache.remove(candidate.fullPath);
                candidate.switched.set(true);
                return null;
            }).when(candidate.switchableInput).switchToRemote();

            AtomicReference<Throwable> evaluationFailure = new AtomicReference<>();
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            CountDownLatch closeStarted = new CountDownLatch(1);
            CountDownLatch closeFinished = new CountDownLatch(1);
            Thread evaluationThread = new Thread(() -> {
                try {
                    context.runQueued();
                } catch (Throwable t) {
                    evaluationFailure.set(t);
                }
            }, "demotion-evaluation");
            Thread closeThread = new Thread(() -> {
                closeStarted.countDown();
                try {
                    context.controller.close();
                } catch (Throwable t) {
                    closeFailure.set(t);
                } finally {
                    closeFinished.countDown();
                }
            }, "demotion-close");

            try {
                evaluationThread.start();
                assertTrue(switchStarted.await(10, TimeUnit.SECONDS));
                closeThread.start();
                assertTrue(closeStarted.await(10, TimeUnit.SECONDS));
                assertBusy(() -> {
                    Thread.State state = closeThread.getState();
                    assertTrue(state == Thread.State.WAITING || state == Thread.State.BLOCKED || state == Thread.State.TIMED_WAITING);
                    assertEquals(1L, closeFinished.getCount());
                });
            } finally {
                finishSwitch.countDown();
                evaluationThread.join(TimeUnit.SECONDS.toMillis(10));
                closeThread.join(TimeUnit.SECONDS.toMillis(10));
            }

            assertFalse(evaluationThread.isAlive());
            assertFalse(closeThread.isAlive());
            assertNull(evaluationFailure.get());
            assertNull(closeFailure.get());
            assertEquals(Lifecycle.State.CLOSED, context.controller.lifecycleState());
            assertTrue(candidate.switched.get());
            assertEquals(1, candidate.attempts.get());
            assertEquals(1, candidate.releaseCallbacks.get());
            verify(candidate.switchableInput).releaseSwitchableCreationReference();
            verify(context.poller).cancel();
            assertControllerIsQuiescent(context.controller);
        }
    }

    public void testPollDrivesPressureEvaluation() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            context.runQueued();
            assertFalse(candidate.switched.get());

            context.putFiller("filler", 20L);
            assertTrue(context.queued.isEmpty());

            context.runPoll();
            context.runQueued();

            assertTrue(candidate.switched.get());
        }
    }

    public void testSweepScansAtMostBoundedWindow() throws Exception {
        try (TestContext context = newContext(1_000L, 0.10d, 0.0d)) {
            AtomicInteger mergeChecks = new AtomicInteger();
            List<TestCandidate> registered = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                registered.add(context.addCandidate("candidate-" + i, 1L, () -> {
                    mergeChecks.incrementAndGet();
                    return true;
                }));
            }

            context.runQueued();

            assertEquals(64, mergeChecks.get());
            assertTrue(registered.stream().noneMatch(candidate -> candidate.switched.get()));
            for (TestCandidate candidate : registered) {
                verify(candidate.switchableInput, times(1)).length();
            }
        }
    }

    public void testStaleTokensAreDrainedWithoutWaitingForPoll() throws Exception {
        try (TestContext context = newContext(100L, 0.50d, 0.10d)) {
            for (int i = 0; i < 150; i++) {
                TestCandidate stale = context.addCandidate("stale-" + i, 1L);
                context.registrations.get(context.registrations.size() - 1).close();
                context.fileCache.remove(stale.fullPath);
                context.fileCache.remove(stale.switchablePath);
            }
            List<TestCandidate> live = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                live.add(context.addCandidate("live-" + i, 1L));
            }
            context.putFiller("filler", 10L);

            context.runQueued();

            assertTrue(live.stream().allMatch(candidate -> candidate.switched.get()));
            assertEquals(10L, context.fileCache.usage());
        }
    }

    public void testStaleTokenDoesNotSwitchReregisteredPathTwice() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate old = context.addCandidate("same", 40L);
            context.registrations.get(0).close();
            TestCandidate current = context.addCandidate("same", 40L);
            context.putFiller("filler", 20L);

            context.runQueued();

            assertEquals(0, old.attempts.get());
            assertEquals(1, current.attempts.get());
            assertTrue(current.switched.get());
            assertControllerIsQuiescent(context.controller);
        }
    }

    public void testRotationLetsSmallerCandidatesPassMergeBlockedFiles() throws Exception {
        try (TestContext context = newContext(10_000L, 0.50d, 0.10d)) {
            for (int i = 0; i < 64; i++) {
                context.addCandidate("blocked-" + i, 100L, () -> true);
            }
            List<TestCandidate> smaller = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                smaller.add(context.addCandidate("smaller-" + i, 1L));
            }

            context.runQueued();
            assertTrue(smaller.stream().noneMatch(candidate -> candidate.switched.get()));

            context.runPoll();
            context.runQueued();

            assertTrue(smaller.stream().allMatch(candidate -> candidate.switched.get()));
        }
    }

    public void testRetryingLargeCandidatesDoNotStarveSmallerCandidate() throws Exception {
        try (TestContext context = newContext(1_000L, 0.10d, 0.0d)) {
            for (int i = 0; i < 16; i++) {
                TestCandidate failing = context.addCandidate("failing-" + i, 10L);
                doAnswer(invocation -> {
                    failing.attempts.incrementAndGet();
                    throw new IOException("persistent switch failure");
                }).when(failing.switchableInput).switchToRemote();
            }
            TestCandidate smaller = context.addCandidate("smaller", 1L);

            context.runQueued();

            assertTrue(smaller.switched.get());
        }
    }

    public void testSuccessfulSwitchProgressIsIndependentOfConcurrentGrowth() throws Exception {
        try (TestContext context = newContext(100L, 0.10d, 0.0d)) {
            List<TestCandidate> registered = new ArrayList<>();
            for (int i = 0; i < 17; i++) {
                TestCandidate candidate = context.addCandidate("candidate-" + i, 1L);
                int index = i;
                doAnswer(invocation -> {
                    candidate.attempts.incrementAndGet();
                    context.fileCache.remove(candidate.fullPath);
                    context.putFiller("growth-" + index, 1L);
                    candidate.switched.set(true);
                    return null;
                }).when(candidate.switchableInput).switchToRemote();
                registered.add(candidate);
            }

            context.runQueued();

            assertTrue(registered.stream().allMatch(candidate -> candidate.switched.get()));
        }
    }

    public void testWatermarkUpdateInvalidatesInProgressPressureSnapshot() throws Exception {
        try (TestContext context = newContext(100L, 0.90d, 0.80d)) {
            AtomicInteger switched = new AtomicInteger();
            List<TestCandidate> candidates = new ArrayList<>();
            // Publish the new snapshot at the per-sweep switch cap so the rescan must re-evaluate the new trigger.
            for (int i = 0; i < 20; i++) {
                TestCandidate candidate = context.addCandidate("candidate-" + i, 1L);
                doAnswer(invocation -> {
                    candidate.attempts.incrementAndGet();
                    context.fileCache.remove(candidate.fullPath);
                    candidate.switched.set(true);
                    if (switched.incrementAndGet() == 16) {
                        context.clusterSettings.applySettings(
                            Settings.builder()
                                .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.95d)
                                .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.50d)
                                .build()
                        );
                    }
                    return null;
                }).when(candidate.switchableInput).switchToRemote();
                candidates.add(candidate);
            }
            context.putFiller("filler", 80L);

            context.runQueued();

            assertEquals(16, switched.get());
            assertEquals(84L, context.fileCache.usage());
            assertEquals(4, candidates.stream().filter(candidate -> candidate.switched.get() == false).count());

            context.controller.requestEvaluation();
            context.runQueued();

            assertEquals(16, switched.get());
        }
    }

    public void testTransientCandidateInspectionFailureRetries() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            Path fullPath = context.root.resolve("full.full");
            Path switchablePath = context.root.resolve("full" + DirectoryUtils.SWITCHABLE_PREFIX);
            context.fileCache.put(fullPath, new WeightedCachedIndexInput(40L));

            SwitchableIndexInput switchableInput = mock(SwitchableIndexInput.class);
            AtomicBoolean switched = new AtomicBoolean();
            AtomicInteger attempts = new AtomicInteger();
            when(switchableInput.length()).thenReturn(40L);
            when(switchableInput.hasCompletedSwitchToRemote()).thenAnswer(invocation -> switched.get());
            doAnswer(invocation -> {
                attempts.incrementAndGet();
                context.fileCache.remove(fullPath);
                switched.set(true);
                return null;
            }).when(switchableInput).switchToRemote();

            AtomicInteger inputReads = new AtomicInteger();
            CachedIndexInput cachedInput = new CachedIndexInput() {
                @Override
                public IndexInput getIndexInput() throws IOException {
                    if (inputReads.incrementAndGet() == 2) {
                        throw new IOException("simulated candidate inspection failure");
                    }
                    return switchableInput;
                }

                @Override
                public long length() {
                    return 0L;
                }

                @Override
                public boolean isClosed() {
                    return false;
                }

                @Override
                public void close() {}
            };
            context.fileCache.put(switchablePath, cachedInput);
            FileCacheDemotionController.Registration registration = context.controller.register(
                switchablePath,
                cachedInput,
                () -> false,
                () -> {}
            );
            context.registrations.add(registration);
            registration.activate();
            context.putFiller("filler", 20L);

            context.runQueued();
            assertFalse(switched.get());
            assertEquals(0, attempts.get());

            context.controller.requestEvaluation();
            context.runQueued();

            assertTrue(switched.get());
            assertEquals(1, attempts.get());
        }
    }

    public void testIncompleteSwitchCleanupRetriesWithoutReleasingCandidate() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            Path fullPath = context.root.resolve("full.full");
            Path switchablePath = context.root.resolve("full" + DirectoryUtils.SWITCHABLE_PREFIX);
            context.fileCache.put(fullPath, new WeightedCachedIndexInput(40L));

            SwitchableIndexInput switchableInput = mock(SwitchableIndexInput.class);
            AtomicBoolean switched = new AtomicBoolean();
            AtomicBoolean completed = new AtomicBoolean();
            AtomicInteger attempts = new AtomicInteger();
            when(switchableInput.length()).thenReturn(40L);
            when(switchableInput.hasCompletedSwitchToRemote()).thenAnswer(invocation -> completed.get());
            doAnswer(invocation -> {
                switched.set(true);
                if (attempts.incrementAndGet() == 2) {
                    context.fileCache.remove(fullPath);
                    completed.set(true);
                }
                return null;
            }).when(switchableInput).switchToRemote();

            CachedIndexInput cachedInput = new TargetCachedIndexInput(switchableInput);
            context.fileCache.put(switchablePath, cachedInput);
            FileCacheDemotionController.Registration registration = context.controller.register(
                switchablePath,
                cachedInput,
                () -> false,
                () -> {}
            );
            context.registrations.add(registration);
            registration.activate();
            context.putFiller("filler", 20L);

            context.runQueued();
            assertEquals(1, attempts.get());
            assertTrue(switched.get());
            assertFalse(completed.get());
            assertNotNull(context.fileCache.get(fullPath));
            context.fileCache.decRef(fullPath);

            context.controller.requestEvaluation();
            context.runQueued();

            assertEquals(2, attempts.get());
            assertTrue(completed.get());
            assertNull(context.fileCache.get(fullPath));
        }
    }

    public void testWatermarkUpdateClearsPressureAuthorization() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            candidate.failNext.set(true);
            context.putFiller("filler", 20L);
            context.runQueued();
            assertEquals(1, candidate.attempts.get());

            context.fileCache.remove(context.root.resolve("filler"));
            context.putFiller("smaller-filler", 15L);
            context.clusterSettings.applySettings(
                Settings.builder()
                    .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.70d)
                    .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.50d)
                    .build()
            );
            context.runQueued();
            assertEquals(1, candidate.attempts.get());

            context.clusterSettings.applySettings(
                Settings.builder()
                    .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.60d)
                    .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.50d)
                    .build()
            );
            context.runQueued();
            assertEquals("Usage below trigger must not inherit the old pressure state", 1, candidate.attempts.get());
        }
    }

    public void testCompatibilityDrainClearsPressureState() throws Exception {
        try (TestContext context = newContext(100L, 0.60d, 0.50d)) {
            TestCandidate candidate = context.addCandidate("full", 40L);
            candidate.failNext.set(true);
            context.putFiller("filler", 20L);
            context.runQueued();
            assertEquals(1, candidate.attempts.get());

            context.fileCache.remove(context.root.resolve("filler"));
            context.putFiller("smaller-filler", 15L);
            candidate.failNext.set(true);
            context.clusterSettings.applySettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.COMPATIBILITY).build()
            );
            context.runQueued();
            assertEquals(2, candidate.attempts.get());

            context.clusterSettings.applySettings(
                Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE).build()
            );
            context.runQueued();
            assertEquals("Usage below trigger must not inherit the old pressure state", 2, candidate.attempts.get());
        }
    }

    private TestContext newContext(long capacity, double trigger, double target) {
        return newContext(capacity, trigger, target, FullFileDemotionSettings.Mode.PRESSURE);
    }

    private TestContext newContext(long capacity, double trigger, double target, FullFileDemotionSettings.Mode mode) {
        Settings settings = Settings.builder()
            .put(FullFileDemotionSettings.MODE.getKey(), mode.name())
            .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), trigger)
            .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), target)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        FileCache fileCache = new FileCache(
            SegmentedCache.<Path, CachedIndexInput>builder()
                .capacity(capacity)
                .concurrencyLevel(1)
                .weigher(CachedIndexInput::length)
                .listener(notification -> {})
                .build()
        );
        Deque<Runnable> queued = new ArrayDeque<>();
        ExecutorService executor = mock(ExecutorService.class);
        AtomicInteger executionRejections = new AtomicInteger();
        doAnswer(invocation -> {
            if (executionRejections.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
                throw new RejectedExecutionException("simulated execution rejection");
            }
            queued.addLast(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Runnable.class));
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.executor(ThreadPool.Names.GENERIC)).thenReturn(executor);
        Scheduler.Cancellable poller = mock(Scheduler.Cancellable.class);
        AtomicReference<Runnable> pollTask = new AtomicReference<>();
        AtomicInteger pollScheduleRejections = new AtomicInteger();
        when(threadPool.scheduleWithFixedDelay(any(Runnable.class), eq(TimeValue.timeValueSeconds(60)), eq(ThreadPool.Names.SAME)))
            .thenAnswer(invocation -> {
                if (pollScheduleRejections.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
                    throw new RejectedExecutionException("simulated poll scheduling rejection");
                }
                pollTask.set(invocation.getArgument(0));
                return poller;
            });

        FileCacheDemotionController controller = new FileCacheDemotionController(
            fileCache,
            threadPool,
            new FullFileDemotionSettings(clusterSettings)
        );
        controller.start();
        return new TestContext(
            fileCache,
            controller,
            queued,
            clusterSettings,
            threadPool,
            executor,
            poller,
            pollTask,
            executionRejections,
            pollScheduleRejections
        );
    }

    private static void assertControllerIsQuiescent(FileCacheDemotionController controller) throws ReflectiveOperationException {
        assertTrue(((Map<?, ?>) controllerField(controller, "candidates")).isEmpty());
        assertTrue(((Collection<?>) controllerField(controller, "rotation")).isEmpty());
        assertNull(controllerField(controller, "poller"));
    }

    @SuppressForbidden(reason = "Test-only internal state inspection without widening production visibility")
    private static Object controllerField(FileCacheDemotionController controller, String name) throws ReflectiveOperationException {
        Field field = FileCacheDemotionController.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(controller);
    }

    private static final class TestContext implements AutoCloseable {
        private final Path root = Path.of("demotion-controller-tests").toAbsolutePath();
        private final FileCache fileCache;
        private final FileCacheDemotionController controller;
        private final Deque<Runnable> queued;
        private final ClusterSettings clusterSettings;
        private final ThreadPool threadPool;
        private final ExecutorService executor;
        private final Scheduler.Cancellable poller;
        private final AtomicReference<Runnable> pollTask;
        private final AtomicInteger executionRejections;
        private final AtomicInteger pollScheduleRejections;
        private final List<FileCacheDemotionController.Registration> registrations = new ArrayList<>();
        private final List<String> demotionOrder = new ArrayList<>();

        private TestContext(
            FileCache fileCache,
            FileCacheDemotionController controller,
            Deque<Runnable> queued,
            ClusterSettings clusterSettings,
            ThreadPool threadPool,
            ExecutorService executor,
            Scheduler.Cancellable poller,
            AtomicReference<Runnable> pollTask,
            AtomicInteger executionRejections,
            AtomicInteger pollScheduleRejections
        ) {
            this.fileCache = fileCache;
            this.controller = controller;
            this.queued = queued;
            this.clusterSettings = clusterSettings;
            this.threadPool = threadPool;
            this.executor = executor;
            this.poller = poller;
            this.pollTask = pollTask;
            this.executionRejections = executionRejections;
            this.pollScheduleRejections = pollScheduleRejections;
        }

        private TestCandidate addCandidate(String name, long weight) throws Exception {
            return addCandidate(name, weight, () -> false);
        }

        private TestCandidate addCandidate(String name, long weight, BooleanSupplier mergeInProgress) throws Exception {
            Path fullPath = root.resolve(name + ".full");
            Path switchablePath = root.resolve(name + DirectoryUtils.SWITCHABLE_PREFIX);
            fileCache.put(fullPath, new WeightedCachedIndexInput(weight));

            SwitchableIndexInput switchableInput = mock(SwitchableIndexInput.class);
            AtomicBoolean switched = new AtomicBoolean();
            AtomicInteger attempts = new AtomicInteger();
            AtomicBoolean failNext = new AtomicBoolean();
            AtomicInteger releaseCallbacks = new AtomicInteger();
            when(switchableInput.length()).thenReturn(weight);
            when(switchableInput.hasCompletedSwitchToRemote()).thenAnswer(invocation -> switched.get());
            doAnswer(invocation -> {
                fileCache.decRef(switchablePath);
                return null;
            }).when(switchableInput).releaseSwitchableCreationReference();
            doAnswer(invocation -> {
                attempts.incrementAndGet();
                if (failNext.compareAndSet(true, false)) {
                    throw new IOException("simulated failure");
                }
                fileCache.remove(fullPath);
                switched.set(true);
                demotionOrder.add(name);
                return null;
            }).when(switchableInput).switchToRemote();

            CachedIndexInput cachedInput = new TargetCachedIndexInput(switchableInput);
            fileCache.put(switchablePath, cachedInput);
            FileCacheDemotionController.Registration registration = controller.register(
                switchablePath,
                cachedInput,
                mergeInProgress,
                releaseCallbacks::incrementAndGet
            );
            registrations.add(registration);
            registration.activate();
            return new TestCandidate(fullPath, switchablePath, switchableInput, switched, attempts, failNext, releaseCallbacks);
        }

        private void rejectNextExecution() {
            executionRejections.incrementAndGet();
        }

        private void rejectNextPollSchedule() {
            pollScheduleRejections.incrementAndGet();
        }

        private void putFiller(String name, long weight) {
            fileCache.put(root.resolve(name), new WeightedCachedIndexInput(weight));
        }

        private void runQueued() {
            while (queued.isEmpty() == false) {
                queued.removeFirst().run();
            }
        }

        private void runPoll() {
            assertNotNull(pollTask.get());
            pollTask.get().run();
        }

        @Override
        public void close() {
            registrations.forEach(FileCacheDemotionController.Registration::close);
            controller.close();
            fileCache.clear();
        }
    }

    private static final class TestCandidate {
        private final Path fullPath;
        private final Path switchablePath;
        private final SwitchableIndexInput switchableInput;
        private final AtomicBoolean switched;
        private final AtomicInteger attempts;
        private final AtomicBoolean failNext;
        private final AtomicInteger releaseCallbacks;

        private TestCandidate(
            Path fullPath,
            Path switchablePath,
            SwitchableIndexInput switchableInput,
            AtomicBoolean switched,
            AtomicInteger attempts,
            AtomicBoolean failNext,
            AtomicInteger releaseCallbacks
        ) {
            this.fullPath = fullPath;
            this.switchablePath = switchablePath;
            this.switchableInput = switchableInput;
            this.switched = switched;
            this.attempts = attempts;
            this.failNext = failNext;
            this.releaseCallbacks = releaseCallbacks;
        }
    }

    private static class WeightedCachedIndexInput implements CachedIndexInput {
        private final long length;

        private WeightedCachedIndexInput(long length) {
            this.length = length;
        }

        @Override
        public IndexInput getIndexInput() {
            return null;
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public boolean isClosed() {
            return false;
        }

        @Override
        public void close() {}
    }

    private static final class TargetCachedIndexInput extends WeightedCachedIndexInput {
        private final SwitchableIndexInput switchableInput;

        private TargetCachedIndexInput(SwitchableIndexInput switchableInput) {
            super(0L);
            this.switchableInput = switchableInput;
        }

        @Override
        public IndexInput getIndexInput() {
            return switchableInput;
        }
    }
}
