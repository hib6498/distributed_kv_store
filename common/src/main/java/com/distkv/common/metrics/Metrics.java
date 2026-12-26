package com.distkv.common.metrics;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Per-stage latency recording. Recording is safe from any thread and does not take a lock, so that
 * measuring a stage does not serialize the threads being measured.
 *
 * <p>A disabled instance never reads the clock, which makes the cost of instrumentation itself
 * measurable by comparing runs with it on and off.
 */
public final class Metrics {

  private static final int SIGNIFICANT_DIGITS = 3;
  private static final long UNSET = Long.MIN_VALUE;
  private static final Metrics DISABLED = new Metrics(false, 0);

  private final boolean enabled;
  private final long warmupNanos;
  private final AtomicLong firstSampleNanos = new AtomicLong(UNSET);
  private final Map<Stage, Recorder> recorders = new EnumMap<>(Stage.class);
  private final Map<Stage, Histogram> totals = new EnumMap<>(Stage.class);
  private final LongAdder errors = new LongAdder();

  private Metrics(boolean enabled, long warmupNanos) {
    this.enabled = enabled;
    this.warmupNanos = warmupNanos;
    if (enabled) {
      for (Stage stage : Stage.values()) {
        recorders.put(stage, new Recorder(SIGNIFICANT_DIGITS));
        totals.put(stage, new Histogram(SIGNIFICANT_DIGITS));
      }
    }
  }

  public static Metrics disabled() {
    return DISABLED;
  }

  /**
   * @param warmupNanos samples are discarded for this long after the first one, so that JIT
   *     compilation and connection setup do not distort the results
   */
  public static Metrics enabled(long warmupNanos) {
    return new Metrics(true, warmupNanos);
  }

  /** Timestamp to pass back to {@link #record}. */
  public long now() {
    return enabled ? System.nanoTime() : 0;
  }

  /** Records the time elapsed since {@code startNanos}. */
  public void record(Stage stage, long startNanos) {
    if (enabled) {
      long end = System.nanoTime();
      recordBetween(stage, startNanos, end);
    }
  }

  public void recordBetween(Stage stage, long startNanos, long endNanos) {
    if (enabled && !warmingUp(endNanos)) {
      recorders.get(stage).recordValue(Math.max(0, endNanos - startNanos));
    }
  }

  /** Records a sample of a stage that holds counts. */
  public void recordCount(Stage stage, long count) {
    if (enabled && !warmingUp(System.nanoTime())) {
      recorders.get(stage).recordValue(count);
    }
  }

  public void error() {
    if (enabled) {
      errors.increment();
    }
  }

  private boolean warmingUp(long nowNanos) {
    long first = firstSampleNanos.get();
    if (first == UNSET) {
      firstSampleNanos.compareAndSet(UNSET, nowNanos);
      first = firstSampleNanos.get();
    }
    return nowNanos - first < warmupNanos;
  }

  /** Table of the samples since the previous call; empty if there were none. */
  public synchronized String intervalReport() {
    if (!enabled) {
      return "";
    }
    Map<Stage, Histogram> interval = new EnumMap<>(Stage.class);
    recorders.forEach(
        (stage, recorder) -> {
          Histogram h = recorder.getIntervalHistogram();
          totals.get(stage).add(h);
          interval.put(stage, h);
        });
    return table("interval", interval);
  }

  /** Table of every sample recorded after warm-up. */
  public synchronized String totalReport() {
    if (!enabled) {
      return "";
    }
    intervalReport(); // folds samples not yet reported into the totals
    return table("total", totals);
  }

  private String table(String title, Map<Stage, Histogram> histograms) {
    if (histograms.values().stream().allMatch(h -> h.getTotalCount() == 0)) {
      return "";
    }
    StringBuilder out = new StringBuilder();
    out.append(
        String.format(
            "--- stage latency, %s (microseconds unless a count), errors=%d ---%n", title, errors.sum()));
    out.append(
        String.format(
            "%-22s %10s %10s %10s %10s %10s%n", "stage", "count", "mean", "p50", "p99", "max"));
    histograms.forEach(
        (stage, h) -> {
          if (h.getTotalCount() > 0) {
            double unit = stage.timed() ? 1_000.0 : 1.0; // nanoseconds to microseconds
            out.append(
                String.format(
                    "%-22s %10d %10.1f %10.1f %10.1f %10.1f%n",
                    stage.label(),
                    h.getTotalCount(),
                    h.getMean() / unit,
                    h.getValueAtPercentile(50) / unit,
                    h.getValueAtPercentile(99) / unit,
                    h.getMaxValue() / unit));
          }
        });
    return out.toString();
  }
}
