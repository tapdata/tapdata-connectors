package io.tapdata.connector.paimon.metrics;

import io.tapdata.connector.paimon.service.PaimonStopController.FinalAttempt;

/** The immutable allowance predates any race between ready publication and permitsPrepare. */
public final class FinalCompactionDecision {
    final boolean hasInitialPrepareBudget, discarded;
    final CompactionDiscardReason discardReason;
    final long identifier;

    public FinalCompactionDecision(
            FinalAttempt attempt,
            long identifier,
            boolean admitted,
            boolean abandoned,
            boolean retained) {
        this.identifier = identifier;
        hasInitialPrepareBudget = attempt.hasInitialPrepareBudget();
        discarded = !admitted && abandoned;
        discardReason =
                !discarded
                        ? null
                        : !hasInitialPrepareBudget
                                ? CompactionDiscardReason.BUDGET_EXHAUSTED
                                : attempt.cancelRequested()
                                        ? CompactionDiscardReason.STOP_CANCELLED
                                        : retained
                                                ? CompactionDiscardReason.BUDGET_EXHAUSTED
                                                : CompactionDiscardReason.NATIVE_FAILURE;
    }
}
