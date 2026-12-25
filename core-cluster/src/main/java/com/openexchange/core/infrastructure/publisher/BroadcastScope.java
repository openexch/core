// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.infrastructure.generated.AdmissionStateDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.ConfigAppliedDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.OrderFaultDecoder;
import com.openexchange.core.infrastructure.generated.OrderFaultKind;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SettleFaultDecoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateDecoder;
import org.agrona.DirectBuffer;

/**
 * Who may receive a BROADCAST egress frame. Two rules, both leader-local transport decisions that never touch
 * replicated state or the emitted bytes:
 *
 * <ol>
 *   <li><b>Channel entitlement by class.</b> The order stream ({@link CoreEventPublisher#CH_ORDERS}) goes only to
 *       GATEWAY (the stream service) and TOOL (the runtime witness); the ME dispatch stream
 *       ({@link CoreEventPublisher#CH_DISPATCH}) only to FORWARDER and TOOL. PRICE and PROJECTOR get
 *       the control channel only. Every other channel is open to every
 *       class. A session's effective mask is what it asked for AND what its class is entitled to.</li>
 *   <li><b>User scope.</b> A frame about a user is offered to a session only if the session's principal may act for
 *       that user. A principal for any user sees everything its mask selects (one flag test on the egress path); a
 *       scoped principal sees a one-user frame only for its own users, and a two-party frame (SettlementApplied: buyer
 *       and seller) only when it may act for BOTH parties, because the frame names the counterparty. A
 *       status about no user (gate, configuration, feed halt) goes to every session on its channel. A frame of a
 *       template this class does not know is never offered to a scoped principal.</li>
 * </ol>
 *
 * <p>Single-threaded (the cluster service thread). {@link #read} decodes a frame's subjects once; the caller reads a
 * frame only when a scoped session wants it, so a cluster whose sessions all hold any-user keys never decodes.</p>
 */
public final class BroadcastScope {

    /** The channels open to every class. */
    static final int COMMON_CHANNELS = CoreEventPublisher.CH_ACKS | CoreEventPublisher.CH_BALANCES
            | CoreEventPublisher.CH_SETTLEMENTS | CoreEventPublisher.CH_SNAPSHOTS | CoreEventPublisher.CH_CONTROL;

    private static final int NO_USER = 0;
    private static final int ONE_USER = 1;
    private static final int TWO_USERS = 2;
    private static final int UNKNOWN = -1;

    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final BalanceUpdateDecoder balanceUpdate = new BalanceUpdateDecoder();
    private final SettlementAppliedDecoder settlementApplied = new SettlementAppliedDecoder();
    private final SettleFaultDecoder settleFault = new SettleFaultDecoder();
    private final OrderEventDecoder orderEvent = new OrderEventDecoder();
    private final MeDispatchDecoder meDispatch = new MeDispatchDecoder();
    private final OrderFaultDecoder orderFault = new OrderFaultDecoder();

    private int kind = UNKNOWN;
    private long userA;
    private long userB;

    /** The broadcast channels a session of {@code cls} may receive; 0 for a session without a class. */
    public static int entitledChannels(final SessionClass cls) {
        if (cls == null) {
            return 0;
        }
        switch (cls) {
            case GATEWAY:   return COMMON_CHANNELS | CoreEventPublisher.CH_ORDERS;
            case FORWARDER: return COMMON_CHANNELS | CoreEventPublisher.CH_DISPATCH;
            case TOOL:      return COMMON_CHANNELS | CoreEventPublisher.CH_ORDERS | CoreEventPublisher.CH_DISPATCH;
            case BRIDGE:
            case ADMIN:
            case TREASURY:
            case REPLICA:   return COMMON_CHANNELS;
            case PRICE:
            case PROJECTOR: return CoreEventPublisher.CH_CONTROL; // no user's frame: they only follow status
            default:        return 0;
        }
    }

    /** Read the user(s) one encoded broadcast frame is about. */
    public void read(final DirectBuffer buffer, final int offset, final int length) {
        kind = UNKNOWN;
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            return;
        }
        header.wrap(buffer, offset);
        if (header.schemaId() != BalanceUpdateDecoder.SCHEMA_ID) {
            return;
        }
        switch (header.templateId()) {
            case BalanceUpdateDecoder.TEMPLATE_ID:
                one(balanceUpdate.wrapAndApplyHeader(buffer, offset, header).userId());
                break;
            case SettleFaultDecoder.TEMPLATE_ID:
                one(settleFault.wrapAndApplyHeader(buffer, offset, header).userId());
                break;
            case OrderEventDecoder.TEMPLATE_ID:
                one(orderEvent.wrapAndApplyHeader(buffer, offset, header).userId());
                break;
            case MeDispatchDecoder.TEMPLATE_ID:
                one(meDispatch.wrapAndApplyHeader(buffer, offset, header).userId());
                break;
            case OrderFaultDecoder.TEMPLATE_ID:
                orderFault.wrapAndApplyHeader(buffer, offset, header);
                if (orderFault.kindRaw() == OrderFaultKind.FEED_HALT.value()) {
                    kind = NO_USER; // a control status; every other kind is about its order's user
                } else {
                    one(orderFault.userId());
                }
                break;
            case SettlementAppliedDecoder.TEMPLATE_ID:
                settlementApplied.wrapAndApplyHeader(buffer, offset, header);
                userA = settlementApplied.buyerUserId();
                userB = settlementApplied.sellerUserId();
                kind = TWO_USERS;
                break;
            case AdmissionStateDecoder.TEMPLATE_ID:
            case ConfigAppliedDecoder.TEMPLATE_ID:
            case StartCheckStateDecoder.TEMPLATE_ID:
                kind = NO_USER;
                break;
            default:
                break;
        }
    }

    private void one(final long userId) {
        userA = userId;
        kind = ONE_USER;
    }

    /** Whether the frame last {@link #read} may be offered to a session holding {@code principal} (a scoped one). */
    public boolean visibleTo(final ClusterPrincipal principal) {
        if (principal.anyUser()) {
            return true;
        }
        switch (kind) {
            case NO_USER:   return true;
            case ONE_USER:  return principal.allowsUser(userA);
            case TWO_USERS: return principal.allowsUser(userA) && principal.allowsUser(userB);
            default:        return false;
        }
    }
}
