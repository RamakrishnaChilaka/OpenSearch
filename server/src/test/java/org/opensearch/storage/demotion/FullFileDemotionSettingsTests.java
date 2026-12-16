/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.demotion;

import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.concurrent.atomic.AtomicInteger;

public class FullFileDemotionSettingsTests extends OpenSearchTestCase {

    public void testDefaultsPreserveCompatibilityMode() {
        FullFileDemotionSettings settings = create(Settings.EMPTY);
        FullFileDemotionSettings.Snapshot snapshot = settings.snapshot();
        assertEquals(FullFileDemotionSettings.Mode.COMPATIBILITY, snapshot.mode());
        assertEquals(0.85d, snapshot.trigger(), 0.0d);
        assertEquals(0.80d, snapshot.target(), 0.0d);
        assertTrue(snapshot.target() < snapshot.trigger());
    }

    public void testPressureWatermarks() {
        FullFileDemotionSettings settings = create(
            Settings.builder()
                .put(FullFileDemotionSettings.MODE.getKey(), "pressure")
                .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.60d)
                .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.50d)
                .build()
        );
        FullFileDemotionSettings.Snapshot snapshot = settings.snapshot();
        assertEquals(FullFileDemotionSettings.Mode.PRESSURE, snapshot.mode());
        assertEquals(0.60d, snapshot.trigger(), 0.0d);
        assertEquals(0.50d, snapshot.target(), 0.0d);
    }

    public void testConfigurationUpdatePublishesOneCoherentSnapshot() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        FullFileDemotionSettings settings = new FullFileDemotionSettings(clusterSettings);
        FullFileDemotionSettings.Snapshot initial = settings.snapshot();
        AtomicInteger updates = new AtomicInteger();
        settings.setUpdateListener(updates::incrementAndGet);

        clusterSettings.applySettings(
            Settings.builder()
                .put(FullFileDemotionSettings.MODE.getKey(), FullFileDemotionSettings.Mode.PRESSURE)
                .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.60d)
                .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.50d)
                .build()
        );

        FullFileDemotionSettings.Snapshot updated = settings.snapshot();
        assertEquals(1, updates.get());
        assertEquals(FullFileDemotionSettings.Mode.PRESSURE, updated.mode());
        assertEquals(0.50d, updated.target(), 0.0d);
        assertEquals(0.60d, updated.trigger(), 0.0d);
        assertNotSame(initial, updated);
    }

    public void testInvalidModeListsValidValues() {
        Settings invalid = Settings.builder().put(FullFileDemotionSettings.MODE.getKey(), "invalid").build();

        IllegalArgumentException failure = expectThrows(IllegalArgumentException.class, () -> create(invalid));

        assertTrue(failure.getMessage().contains("expected one of [COMPATIBILITY, PRESSURE]"));
    }

    public void testTargetMustBeLowerThanTrigger() {
        Settings invalid = Settings.builder()
            .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.50d)
            .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.60d)
            .build();
        expectThrows(IllegalArgumentException.class, () -> create(invalid));
    }

    public void testClusterSettingsRejectInvalidWatermarksWithoutCreatingDemotionSettings() {
        Settings invalid = Settings.builder()
            .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.50d)
            .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.60d)
            .build();

        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(invalid, true));
    }

    public void testTargetOnlyUpdateIsValidatedAgainstDefaultTrigger() {
        Settings invalid = Settings.builder().put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.95d).build();
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(invalid, true));
    }

    public void testTriggerOnlyChangeIsValidWithExistingTargetInSameScope() {
        Settings current = Settings.builder()
            .put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.90d)
            .put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), 0.60d)
            .build();
        Settings updated = Settings.builder().put(current).put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), 0.70d).build();
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);

        clusterSettings.validate(updated, true);
    }

    public void testNonFiniteWatermarksAreRejected() {
        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        Settings nanTrigger = Settings.builder().put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), "NaN").build();
        Settings nanTarget = Settings.builder().put(FullFileDemotionSettings.TARGET_WATERMARK.getKey(), "NaN").build();

        expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(nanTrigger, true));
        expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(nanTarget, true));
        expectThrows(IllegalArgumentException.class, () -> create(nanTrigger));

        // Infinite values never reach the watermark validation because the range check of the parser rejects them.
        Settings infiniteTrigger = Settings.builder().put(FullFileDemotionSettings.TRIGGER_WATERMARK.getKey(), "Infinity").build();
        expectThrows(IllegalArgumentException.class, () -> clusterSettings.validate(infiniteTrigger, true));
    }

    private FullFileDemotionSettings create(Settings settings) {
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        return new FullFileDemotionSettings(clusterSettings);
    }
}
