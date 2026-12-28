/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum GateReason
{
    ADMIN((short)0),

    RETENTION_BUDGET((short)1),

    BRIDGE_HALT((short)2),

    RECOVERY((short)3),

    ME_CAPACITY((short)4),

    GENESIS((short)5),

    APPLY_FAULT((short)6),


    /**
     * v7: a reason bit of its own
     */
    ME_LEG_LIVE((short)7),


    /**
     * v7: a reason bit of its own
     */
    ME_BEHAVIOR((short)8),


    /**
     * v14: global gate only: a check after a leader change is open
     */
    START_CHECK((short)9),


    /**
     * v14: global gate only: proven that the core lost a part of its log that its match engine or its money database still has. ADMIN OPEN is refused
     */
    CORE_BEHIND((short)10),


    /**
     * v14: global gate only: the match engine reports a journal head below the cursor this core had when the check opened. Ends by itself when a higher head is reported
     */
    MATCH_BEHIND((short)11),


    /**
     * v15: market gate only: a market added to a running core whose book the match engine has not reported yet (MeMarketAdded 69). Set and cleared by the core only, an ADMIN command can do neither
     */
    BOOK_PENDING((short)12),


    /**
     * v14: global gate only: no FORWARDER or no BRIDGE session has been registered for 5 seconds of log time. Ends by itself when both are registered. ADMIN OPEN is refused
     */
    NO_MATCHING((short)13),


    /**
     * v15: global gate only: ExchangeHold closed the exchange for order entry, cancels and money. Only its lift ends it; ADMIN OPEN is refused
     */
    EXCHANGE_HELD((short)14),


    /**
     * v15: global gate only: ExchangeSeal closed the exchange for good
     */
    EXCHANGE_SEALED((short)15),


    /**
     * v15: global gate only: no create and no amend is given to the match engine, a cancel makes it forget the command first. Set by OrderEntryGate 73 while a start check waits for the match engine; ended by an ordinary OPEN
     */
    CANCELS_ONLY((short)16),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    GateReason(final short value)
    {
        this.value = value;
    }

    /**
     * The raw encoded value in the Java type representation.
     *
     * @return the raw value encoded.
     */
    public short value()
    {
        return value;
    }

    /**
     * Lookup the enum value representing the value.
     *
     * @param value encoded to be looked up.
     * @return the enum value representing the value.
     */
    public static GateReason get(final short value)
    {
        switch (value)
        {
            case 0: return ADMIN;
            case 1: return RETENTION_BUDGET;
            case 2: return BRIDGE_HALT;
            case 3: return RECOVERY;
            case 4: return ME_CAPACITY;
            case 5: return GENESIS;
            case 6: return APPLY_FAULT;
            case 7: return ME_LEG_LIVE;
            case 8: return ME_BEHAVIOR;
            case 9: return START_CHECK;
            case 10: return CORE_BEHIND;
            case 11: return MATCH_BEHIND;
            case 12: return BOOK_PENDING;
            case 13: return NO_MATCHING;
            case 14: return EXCHANGE_HELD;
            case 15: return EXCHANGE_SEALED;
            case 16: return CANCELS_ONLY;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
