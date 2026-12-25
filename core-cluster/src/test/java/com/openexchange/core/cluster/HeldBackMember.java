// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import io.aeron.Counter;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.Cluster;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Test only: stops the consensus module of one member for a while from the moment another member is elected, so that it
 * has voted and joins the new term late, as a member on an overloaded host does.
 */
final class HeldBackMember {

    private volatile ConsensusModule.Context elected;
    private volatile long holdNs;
    private volatile boolean held;

    /** Before the launch of the member that is held back. */
    void install(final ConsensusModule.Context member) {
        member.idleStrategySupplier(() -> new Idle(new BackoffIdleStrategy()));
    }

    /** Hold it once, for {@code ms}, when {@code other} becomes the leader; {@code other} must outlive that moment. */
    void holdWhenElected(final ConsensusModule.Context other, final long ms) {
        holdNs = TimeUnit.MILLISECONDS.toNanos(ms);
        elected = other;
    }

    /** The time was held back in full. */
    boolean held() {
        return held;
    }

    private void step() {
        final ConsensusModule.Context other = elected;
        if (other == null) {
            return;
        }
        final Counter role = other.clusterNodeRoleCounter();
        if (role == null || role.isClosed() || role.get() != Cluster.Role.LEADER.code()) {
            return;
        }
        elected = null;
        final long until = System.nanoTime() + holdNs;
        while (System.nanoTime() - until < 0) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        held = true;
    }

    /** The consensus module idles once per duty cycle. */
    private final class Idle implements IdleStrategy {
        private final IdleStrategy idle;

        Idle(final IdleStrategy idle) {
            this.idle = idle;
        }

        @Override
        public void idle(final int workCount) {
            step();
            idle.idle(workCount);
        }

        @Override
        public void idle() {
            idle.idle();
        }

        @Override
        public void reset() {
            idle.reset();
        }

        @Override
        public String alias() {
            return "held-back";
        }
    }
}
