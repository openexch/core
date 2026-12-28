// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import java.security.SecureRandom;

/**
 * The bucket hash of the engine's tables. Request and client order ids are chosen by clients, so the hash is keyed:
 * SipHash-1-3 over the three words of the key, under a secret drawn once per process. Without the secret nobody can choose
 * ids that meet in one bucket.
 *
 * <p><b>Members have different secrets.</b> A hash therefore decides where a row sits and how long a lookup takes, and
 * nothing else: no table lists its rows in bucket order.</p>
 */
final class KeyHash {

    static final KeyHash PROCESS = random();

    private final long k0;
    private final long k1;

    KeyHash(final long k0, final long k1) {
        this.k0 = k0;
        this.k1 = k1;
    }

    private static KeyHash random() {
        final SecureRandom r = new SecureRandom();
        return new KeyHash(r.nextLong(), r.nextLong());
    }

    /** SipHash-1-3 of exactly three words (no length block: every message has the same length), folded to 32 bits. */
    int hash(final long a, final long b, final long c) {
        long v0 = k0 ^ 0x736f6d6570736575L;
        long v1 = k1 ^ 0x646f72616e646f6dL;
        long v2 = k0 ^ 0x6c7967656e657261L;
        long v3 = k1 ^ 0x7465646279746573L;
        for (int i = 0; i < 6; i++) { // three message words, then three finalization rounds
            final long m = i == 0 ? a : i == 1 ? b : i == 2 ? c : 0L;
            if (i == 3) {
                v2 ^= 0xff;
            }
            v3 ^= m;
            v0 += v1;
            v1 = Long.rotateLeft(v1, 13) ^ v0;
            v0 = Long.rotateLeft(v0, 32);
            v2 += v3;
            v3 = Long.rotateLeft(v3, 16) ^ v2;
            v0 += v3;
            v3 = Long.rotateLeft(v3, 21) ^ v0;
            v2 += v1;
            v1 = Long.rotateLeft(v1, 17) ^ v2;
            v2 = Long.rotateLeft(v2, 32);
            v0 ^= m;
        }
        final long h = v0 ^ v1 ^ v2 ^ v3;
        return (int) (h ^ (h >>> 32));
    }

    /**
     * The hash of an id the core or the operator hands out (order, user). Nobody chooses these to collide, so two keyed
     * multiplications do, in a tenth of the time.
     */
    int hash(final long id) {
        long h = (id ^ k1) * (k0 | 1L);
        h = (h ^ (h >>> 32)) * 0x9E3779B97F4A7C15L;
        return (int) (h >>> 32);
    }
}
