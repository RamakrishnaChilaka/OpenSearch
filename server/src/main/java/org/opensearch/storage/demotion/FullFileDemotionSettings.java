/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.storage.demotion;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Settings for pressure-driven full-file demotion.
 * Dynamic mode or watermark changes publish a new snapshot, so an active
 * demotion episode must satisfy the updated trigger before continuing.
 *
 * @opensearch.experimental
 */
@ExperimentalApi
public final class FullFileDemotionSettings {
    private static final String PREFIX = "cluster.filecache.full_file_demotion.";

    /**
     * Selects when uploaded full files transition to block-backed reads.
     *
     * @opensearch.experimental
     */
    @ExperimentalApi
    public enum Mode {
        COMPATIBILITY,
        PRESSURE;

        private static Mode parse(String value) {
            try {
                return valueOf(value.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                    "invalid full-file demotion mode [" + value + "], expected one of [COMPATIBILITY, PRESSURE]",
                    e
                );
            }
        }
    }

    public static final Setting<Mode> MODE = new Setting<>(
        PREFIX + "mode",
        Mode.COMPATIBILITY.name(),
        Mode::parse,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    public static final Setting<Double> TRIGGER_WATERMARK = Setting.doubleSetting(
        PREFIX + "trigger_watermark",
        0.85d,
        0.0d,
        1.0d,
        new TriggerWatermarkValidator(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    public static final Setting<Double> TARGET_WATERMARK = Setting.doubleSetting(
        PREFIX + "target_watermark",
        0.80d,
        0.0d,
        1.0d,
        new TargetWatermarkValidator(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    private volatile Snapshot snapshot;
    private volatile Runnable updateListener = () -> {};

    public FullFileDemotionSettings(ClusterSettings clusterSettings) {
        Mode mode = clusterSettings.get(MODE);
        double trigger = clusterSettings.get(TRIGGER_WATERMARK);
        double target = clusterSettings.get(TARGET_WATERMARK);
        snapshot = new Snapshot(mode, target, trigger);

        clusterSettings.addSettingsUpdateConsumer(
            this::updateSnapshot,
            List.of(MODE, TARGET_WATERMARK, TRIGGER_WATERMARK),
            settings -> validateWatermarks(TARGET_WATERMARK.get(settings), TRIGGER_WATERMARK.get(settings))
        );
    }

    private void updateSnapshot(Settings settings) {
        Mode mode = MODE.get(settings);
        double target = TARGET_WATERMARK.get(settings);
        double trigger = TRIGGER_WATERMARK.get(settings);
        snapshot = new Snapshot(mode, target, trigger);
        updateListener.run();
    }

    private static void validateWatermarks(double target, double trigger) {
        if (Double.isFinite(target) == false || Double.isFinite(trigger) == false) {
            throw new IllegalArgumentException(
                "full-file demotion watermarks must be finite, got target [" + target + "] and trigger [" + trigger + "]"
            );
        }
        if (target >= trigger) {
            throw new IllegalArgumentException("full-file demotion target watermark must be lower than the trigger watermark");
        }
    }

    private static final class TriggerWatermarkValidator implements Setting.Validator<Double> {
        @Override
        public void validate(Double value) {}

        @Override
        public void validate(Double trigger, Map<Setting<?>, Object> settings) {
            validateWatermarks((double) settings.get(TARGET_WATERMARK), trigger);
        }

        @Override
        public Iterator<Setting<?>> settings() {
            return Collections.<Setting<?>>singletonList(TARGET_WATERMARK).iterator();
        }
    }

    private static final class TargetWatermarkValidator implements Setting.Validator<Double> {
        @Override
        public void validate(Double value) {}

        @Override
        public void validate(Double target, Map<Setting<?>, Object> settings) {
            validateWatermarks(target, (double) settings.get(TRIGGER_WATERMARK));
        }

        @Override
        public Iterator<Setting<?>> settings() {
            return Collections.<Setting<?>>singletonList(TRIGGER_WATERMARK).iterator();
        }
    }

    void setUpdateListener(Runnable updateListener) {
        this.updateListener = updateListener == null ? () -> {} : updateListener;
    }

    Snapshot snapshot() {
        return snapshot;
    }

    record Snapshot(Mode mode, double target, double trigger) {
    }
}
