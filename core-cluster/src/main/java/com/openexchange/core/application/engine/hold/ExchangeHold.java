// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.hold;

import com.openexchange.core.domain.ExchangeState;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.nio.charset.StandardCharsets;

/**
 * The hold of an exchange, and its seal: {@code OPEN -> HELD -> SEALED}. Only a lift
 * leads from HELD back to OPEN, and nothing leads out of SEALED. The seal needs the hold first, because only a held
 * exchange can reach an end that somebody can compare.
 *
 * <p>All of it is replicated and in the snapshot, except the two counters. It comes from the log only: no setting
 * reads or writes it. Times are log times in the cluster's unit. The gate, the feed and the money are the engine's;
 * this class holds the state and judges ids.</p>
 */
public final class ExchangeHold {

    public static final int ID_BYTES = 64;
    private static final int MIN_ID = 8;

    // ---- replicated ----
    private ExchangeState state = ExchangeState.OPEN;
    private String restoreId = "";
    private String successorBranch = "";
    private String lastLiftedRestoreId = "";
    private long heldAt;
    private long heldLogPosition;
    private long heldMoneySeq;
    private long sealedAt;
    private long sealedLogPosition;
    private long sealedMoneySeq;
    private long sealedFeedCursor;
    private int acceptedMissing;

    // ---- node-local ----
    private long refusedCount;
    private long droppedCount;

    /** 8 to 64 of {@code a-z 0-9 -}, the first a letter or a digit. */
    public static boolean validId(final String id) {
        if (id.length() < MIN_ID || id.length() > ID_BYTES || id.charAt(0) == '-') {
            return false;
        }
        for (int i = 0; i < id.length(); i++) {
            final char c = id.charAt(i);
            if ((c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-') {
                return false;
            }
        }
        return true;
    }

    // ---- transitions; the engine judged them ----

    public void hold(final String id, final long logTime, final long logPosition, final long moneySeq) {
        state = ExchangeState.HELD;
        restoreId = id;
        heldAt = logTime;
        heldLogPosition = logPosition;
        heldMoneySeq = moneySeq;
    }

    public void lift() {
        state = ExchangeState.OPEN;
        lastLiftedRestoreId = restoreId;
        restoreId = "";
        heldAt = 0L;
        heldLogPosition = 0L;
        heldMoneySeq = 0L;
    }

    public void seal(final String branch, final int missing, final long logTime, final long logPosition, final long moneySeq,
                     final long feedCursor) {
        state = ExchangeState.SEALED;
        successorBranch = branch;
        acceptedMissing = missing;
        sealedAt = logTime;
        sealedLogPosition = logPosition;
        sealedMoneySeq = moneySeq;
        sealedFeedCursor = feedCursor;
    }

    // ---- reads ----

    public ExchangeState state() {
        return state;
    }

    /** Neither held nor sealed. */
    public boolean open() {
        return state == ExchangeState.OPEN;
    }

    public boolean held() {
        return state == ExchangeState.HELD;
    }

    public boolean sealed() {
        return state == ExchangeState.SEALED;
    }

    public String restoreId() {
        return restoreId;
    }

    public String successorBranch() {
        return successorBranch;
    }

    public String lastLiftedRestoreId() {
        return lastLiftedRestoreId;
    }

    public long heldAt() {
        return heldAt;
    }

    public long heldLogPosition() {
        return heldLogPosition;
    }

    public long heldMoneySeq() {
        return heldMoneySeq;
    }

    public long sealedAt() {
        return sealedAt;
    }

    public long sealedLogPosition() {
        return sealedLogPosition;
    }

    public long sealedMoneySeq() {
        return sealedMoneySeq;
    }

    public int acceptedMissing() {
        return acceptedMissing;
    }

    public void countRefused() {
        refusedCount++;
    }

    public void countDropped() {
        droppedCount++;
    }

    public long refusedCount() {
        return refusedCount;
    }

    public long droppedCount() {
        return droppedCount;
    }

    // ---------------------------------------------------------------- the image

    public static final int IMAGE_BYTES = 64 + 3 * ID_BYTES;

    /**
     * Native byte order: {@code state i32 @0, acceptedMissing i32 @4, heldAt i64 @8, heldLogPosition @16, heldMoneySeq
     * @24, sealedAt @32, sealedLogPosition @40, sealedMoneySeq @48, sealedFeedCursor @56}, then the ids as ASCII, each
     * filled with zeros to {@value #ID_BYTES}: restoreId @64, successorBranch @128, lastLiftedRestoreId @192.
     */
    public int write(final MutableDirectBuffer dst, final int at) {
        dst.putInt(at, state.code());
        dst.putInt(at + 4, acceptedMissing);
        dst.putLong(at + 8, heldAt);
        dst.putLong(at + 16, heldLogPosition);
        dst.putLong(at + 24, heldMoneySeq);
        dst.putLong(at + 32, sealedAt);
        dst.putLong(at + 40, sealedLogPosition);
        dst.putLong(at + 48, sealedMoneySeq);
        dst.putLong(at + 56, sealedFeedCursor);
        writeId(dst, at + 64, restoreId);
        writeId(dst, at + 64 + ID_BYTES, successorBranch);
        writeId(dst, at + 64 + 2 * ID_BYTES, lastLiftedRestoreId);
        return at + IMAGE_BYTES;
    }

    private static void writeId(final MutableDirectBuffer dst, final int at, final String id) {
        dst.setMemory(at, ID_BYTES, (byte) 0);
        dst.putBytes(at, id.getBytes(StandardCharsets.US_ASCII));
    }

    public void read(final DirectBuffer src, final int at, final int length) {
        if (length != IMAGE_BYTES) {
            throw new IllegalStateException("balance snapshot EXCHANGE_HOLD section is " + length + " bytes, not " + IMAGE_BYTES);
        }
        state = ExchangeState.fromCode(src.getInt(at));
        if (state == null) {
            throw new IllegalStateException("balance snapshot EXCHANGE_HOLD section has the unknown state " + src.getInt(at));
        }
        acceptedMissing = src.getInt(at + 4);
        heldAt = src.getLong(at + 8);
        heldLogPosition = src.getLong(at + 16);
        heldMoneySeq = src.getLong(at + 24);
        sealedAt = src.getLong(at + 32);
        sealedLogPosition = src.getLong(at + 40);
        sealedMoneySeq = src.getLong(at + 48);
        sealedFeedCursor = src.getLong(at + 56);
        restoreId = readId(src, at + 64, "restoreId");
        successorBranch = readId(src, at + 64 + ID_BYTES, "successorBranch");
        lastLiftedRestoreId = readId(src, at + 64 + 2 * ID_BYTES, "lastLiftedRestoreId");
    }

    private static String readId(final DirectBuffer src, final int at, final String name) {
        int n = 0;
        while (n < ID_BYTES && src.getByte(at + n) != 0) {
            n++;
        }
        for (int i = n; i < ID_BYTES; i++) {
            if (src.getByte(at + i) != 0) {
                throw new IllegalStateException("balance snapshot EXCHANGE_HOLD section: " + name + " has bytes after its end");
            }
        }
        final byte[] b = new byte[n];
        src.getBytes(at, b);
        return new String(b, StandardCharsets.ISO_8859_1);
    }

    /** Null when the restored state is one that commands can have made, judged with the scalars of the image. */
    public String restoreBreach(final long lastLogTime, final long moneySeq, final long feedCursor) {
        if (!lastLiftedRestoreId.isEmpty() && !validId(lastLiftedRestoreId)) {
            return "the lifted id '" + lastLiftedRestoreId + "' is no id";
        }
        if (open() ? !restoreId.isEmpty() : !validId(restoreId) || restoreId.equals(lastLiftedRestoreId)) {
            return state + " with the restore id '" + restoreId + "' (last lifted '" + lastLiftedRestoreId + "')";
        }
        if (open() ? heldAt != 0 || heldLogPosition != 0 || heldMoneySeq != 0
                : heldAt < 0 || heldAt > lastLogTime || heldLogPosition < 0 || heldMoneySeq < 0 || heldMoneySeq > moneySeq) {
            return state + " with the hold {" + heldAt + ", " + heldLogPosition + ", " + heldMoneySeq + "} at log time "
                    + lastLogTime + ", money sequence " + moneySeq;
        }
        if (!sealed()) {
            return successorBranch.isEmpty() && acceptedMissing == 0 && sealedAt == 0 && sealedLogPosition == 0
                    && sealedMoneySeq == 0 && sealedFeedCursor == 0 ? null : state + " with the record of a seal";
        }
        if (!validId(successorBranch) || sealedAt < heldAt || sealedAt > lastLogTime || sealedLogPosition < heldLogPosition) {
            return "sealed for '" + successorBranch + "' at {" + sealedAt + ", " + sealedLogPosition + "}, held at {" + heldAt
                    + ", " + heldLogPosition + "}, log time " + lastLogTime;
        }
        return sealedMoneySeq == moneySeq && sealedFeedCursor == feedCursor ? null
                : "sealed at money sequence " + sealedMoneySeq + " and feed cursor " + sealedFeedCursor + ", but the image has "
                        + moneySeq + " and " + feedCursor;
    }
}
