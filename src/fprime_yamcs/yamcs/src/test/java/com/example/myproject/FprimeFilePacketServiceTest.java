package com.example.myproject;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class FprimeFilePacketServiceTest {

    @Test
    void filePacketTypesAreNotCfdp() {
        // Fw::FilePacket::Type START, DATA, END, CANCEL
        for (int type = 0; type <= 3; type++) {
            assertFalse(FprimeFilePacketService.isCfdpPdu((byte) type));
        }
        // Unknown types below the CFDP version bits stay with the file packet path (warned)
        assertFalse(FprimeFilePacketService.isCfdpPdu((byte) 0x04));
        assertFalse(FprimeFilePacketService.isCfdpPdu((byte) 0x1F));
    }

    @Test
    void cfdpVersionBitsAreCfdp() {
        // Version 001 with every combination of the remaining header flags
        for (int first = 0x20; first <= 0x3F; first++) {
            assertTrue(FprimeFilePacketService.isCfdpPdu((byte) first));
        }
        assertTrue(FprimeFilePacketService.isCfdpPdu((byte) 0xFF));
    }

    @Test
    void cfdpPduDropsSpacePacketHeaderAndDescriptor() {
        byte[] packet = { 0x00, 0x03, (byte) 0xC0, 0x00, 0x00, 0x05, 0x00, 0x03, 0x24, 0x11, 0x22, 0x33 };
        assertArrayEquals(new byte[] { 0x24, 0x11, 0x22, 0x33 }, FprimeFilePacketService.cfdpPdu(packet));
    }

    @Test
    void bucketObjectNamesAreRelativeAndNormalized() {
        assertEquals("DpCat/a.fdp", FprimeFilePacketService.bucketObjectName("./DpCat/a.fdp"));
        assertEquals("DpCat/a.fdp", FprimeFilePacketService.bucketObjectName("/DpCat/a.fdp"));
        assertEquals("a.fdp", FprimeFilePacketService.bucketObjectName("DpCat/../a.fdp"));
    }

    @Test
    void bucketObjectNamesNeverEscapeTheRoot() {
        assertEquals("etc/passwd", FprimeFilePacketService.bucketObjectName("../../etc/passwd"));
        assertEquals("b", FprimeFilePacketService.bucketObjectName("a/../../b"));
        for (String destination : new String[] { "", "/", ".", "..", "../..", "a/..", "a\u0000b.fdp" }) {
            assertNull(FprimeFilePacketService.bucketObjectName(destination), destination);
        }
    }
}
