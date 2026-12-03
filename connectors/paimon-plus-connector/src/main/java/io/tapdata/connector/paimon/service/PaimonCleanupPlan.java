package io.tapdata.connector.paimon.service;

import java.util.ArrayDeque;
import java.util.Deque;

/** Cleanup only: a failed step is retried, successfully closed native handles are never closed again. */
public final class PaimonCleanupPlan {
    private final Deque<PaimonStopController.CheckedRunnable> steps = new ArrayDeque<>();
    public PaimonCleanupPlan add(PaimonStopController.CheckedRunnable step) { steps.addLast(step); return this; }
    public void run() throws Exception {
        while (!steps.isEmpty()) {
            steps.getFirst().run();
            steps.removeFirst();
        }
    }
}
