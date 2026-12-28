// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.MemberShadowFaults;
import com.openexchange.cluster.member.MemberShadowHousekeeping;

import java.util.Objects;

/**
 * Test seams for the negative controls: each test's control switches one
 * rule off through a package-private seam. {@link #afterTailFrames} pauses the tail after {@code n} applied frames
 * by running {@code hook} on the service thread (a test kills the driver while it blocks). Every other seam switches
 * exactly one rule off so its test can show the RED it guards. Production uses {@link #NONE}, which is never
 * modified ({@link #testing()} hands out a fresh instance).
 */
final class ShadowFaults implements MemberShadowFaults {
    static final ShadowFaults NONE = new ShadowFaults();

    private long tailFrames = -1;
    private Runnable tailHook = () -> { };
    /** Control: the precondition of a virtual genesis answers "holds" even on a pruned log. */
    boolean virtualGenesisPreconditionFaked;
    /** Control: the tail rule stops at the first TAIL position it cannot use instead of going down. */
    boolean tailIterationOff;
    /** The engine refuses the image AFTER {@code applier.restore} was entered (a digest-valid producer bug). */
    boolean failAfterRestore;
    /** Control: a failure after restore tries the restore again instead of halting. */
    boolean secondAttemptAllowed;
    /** Control: every SKIP candidate is treated as skip-safe. */
    boolean skipSafeOff;
    /** Control: the tail adapter does not update the service's term id on a term event. */
    boolean tailTermUpdateOff;
    /** Control: {@code onTakeSnapshot} ignores the skip window (the window clause off). */
    boolean windowClauseOff;
    /** Control: open, close and timer entries are stamped with the engine's previous position. */
    boolean rf3StampOff;
    /** Control: timer ids are built from term 0 whatever the service's term id. */
    boolean timerIdsFromTermZero;
    /**
     * Kill test: runs on the service thread right after {@code onTakeSnapshot} returned, before Aeron's
     * own {@code awaitRecordingComplete}; the test kills the member there.
     */
    Runnable afterTakeSnapshot;
    /**
     * Long tail test: called on the service thread after every applied tail frame with the frame count
     * (the egress-queue and heap sampler).
     */
    java.util.function.LongConsumer tailFrameObserver;

    // ---- the follower producer's seams (each switches one rule off, or injects one fault)
    /** Designation off: every FOLLOWER produces. */
    boolean designationOff;
    /** The role leg off: the leader produces too. */
    boolean producerOnLeader;
    /** The skip-window leg off. */
    boolean alignedGuardOff;
    /** The readiness leg off. */
    boolean readyGuardOff;
    /** A restore that takes this long. */
    long restoreDelayMs;
    /** The window budget leg off. */
    boolean windowGuardOff;
    /** What the overdue image rule reads as the disk's use, in percent; below 0: the measured one. */
    volatile int diskUsedPct = -1;
    /** The capacity catch removed: an oversize image fails the callback. */
    boolean capacityGuardOff;
    /** Designation reads the log's term event only (a mid-term restart never sees it). */
    boolean leaderFromLogOnly;
    /** No abort on becoming LEADER: an in-flight write finishes. */
    boolean leaderFinishesWrite;
    /** The crashed-write sweep off. */
    boolean sweepOff;
    /** The floor-side witness alarm off. */
    boolean witnessAlarmOff;
    /** The serialize runs in doBackgroundWork after the action instead of inside the callback. */
    boolean produceOutsideCallback;
    /** The readiness leg reads not-ready (a readiness withdrawal right before the action). */
    boolean notReadyInjected;
    /** Replaces the commit wire's leader id ({@code >= 0}); -1 leaves it. */
    int wireLeaderOverride = -1;
    /** Sleeps this long on the service thread after the producer's serialize (a slow serialize). */
    long producerSerializeDelayMs;
    /** Builds the member's shadow writer instead of the production constructor (a slow or crashing writer). */
    MemberShadowHousekeeping.WriterFactory writerFactory;
    /**
     * Snapshot telemetry control: the reported state hash mixes in the member id (a node-local input), so the
     * replica comparison of {@code core_snapshot_state_hash} must fail.
     */
    boolean stateHashMixesMemberId;

    static ShadowFaults afterTailFrames(final long n, final Runnable hook) {
        if (n < 0) {
            throw new IllegalArgumentException("n must be >= 0: " + n);
        }
        final ShadowFaults f = new ShadowFaults();
        f.tailFrames = n;
        f.tailHook = Objects.requireNonNull(hook, "hook");
        return f;
    }

    /** A fresh, modifiable instance for a negative control. */
    static ShadowFaults testing() {
        return new ShadowFaults();
    }

    @Override
    public void onTailFrame(final long applied) {
        if (tailFrameObserver != null) {
            tailFrameObserver.accept(applied);
        }
        if (applied == tailFrames) {
            tailHook.run();
        }
    }

    @Override
    public boolean virtualGenesisPreconditionFaked() {
        return virtualGenesisPreconditionFaked;
    }

    @Override
    public boolean tailIterationOff() {
        return tailIterationOff;
    }

    @Override
    public boolean failAfterRestore() {
        return failAfterRestore;
    }

    @Override
    public boolean secondAttemptAllowed() {
        return secondAttemptAllowed;
    }

    @Override
    public boolean skipSafeOff() {
        return skipSafeOff;
    }

    @Override
    public boolean tailTermUpdateOff() {
        return tailTermUpdateOff;
    }

    @Override
    public boolean designationOff() {
        return designationOff;
    }

    @Override
    public boolean producerOnLeader() {
        return producerOnLeader;
    }

    @Override
    public boolean alignedGuardOff() {
        return alignedGuardOff;
    }

    @Override
    public boolean readyGuardOff() {
        return readyGuardOff;
    }

    @Override
    public long restoreDelayMs() {
        return restoreDelayMs;
    }

    @Override
    public int diskUsedPct(final int measured) {
        return diskUsedPct < 0 ? measured : diskUsedPct;
    }

    @Override
    public boolean windowGuardOff() {
        return windowGuardOff;
    }

    @Override
    public boolean capacityGuardOff() {
        return capacityGuardOff;
    }

    @Override
    public boolean leaderFromLogOnly() {
        return leaderFromLogOnly;
    }

    @Override
    public boolean leaderFinishesWrite() {
        return leaderFinishesWrite;
    }

    @Override
    public boolean notReadyInjected() {
        return notReadyInjected;
    }

    @Override
    public int wireLeaderOverride() {
        return wireLeaderOverride;
    }

    @Override
    public long producerSerializeDelayMs() {
        return producerSerializeDelayMs;
    }
}
