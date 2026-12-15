package com.example.myproject;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.yamcs.utils.TimeEncoding;

class FprimePacketPreprocessorTest {

    private static final int OFFSET = 3;

    @BeforeAll
    static void setUpTime() {
        TimeEncoding.setUp();
    }

    private static long generationTime(int seconds, int useconds) {
        byte[] bytes = new byte[OFFSET + 8];
        ByteBuffer.wrap(bytes).putInt(OFFSET, seconds).putInt(OFFSET + 4, useconds);
        return FprimePacketPreprocessor.generationTime(bytes, OFFSET);
    }

    @Test
    void generationTimeIsTheUtcTimeOfTheTag() {
        assertEquals("2023-11-14T22:13:20.123Z", TimeEncoding.toString(generationTime(1700000000, 123456)));
    }

    @Test
    void generationTimeMatchesYamcsConversionOfUnixTime() {
        assertEquals(TimeEncoding.fromUnixMillisec(1700000000123L), generationTime(1700000000, 123999));
    }

    @Test
    void secondsAreUnsigned() {
        assertEquals("2106-02-07T06:28:15.999Z", TimeEncoding.toString(generationTime(-1, 999999)));
    }
}
