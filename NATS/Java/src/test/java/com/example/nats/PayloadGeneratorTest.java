package com.example.nats;

import com.example.nats.benchmark.PayloadGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PayloadGeneratorTest {

    @Test
    @DisplayName("Generated payload must be exactly 10KB and pass integrity validation")
    void test10KbPayloadGenerationAndValidation() {
        String queueName = "queue_042";
        long sequence = 1337L;

        byte[] payload = PayloadGenerator.generate10KbPayload(queueName, sequence);

        assertNotNull(payload);
        assertEquals(10 * 1024, payload.length, "Payload size must be exactly 10,240 bytes (10KB)");
        assertTrue(PayloadGenerator.validatePayload(payload), "Payload must pass CRC32 and magic header validation");
        assertEquals(sequence, PayloadGenerator.extractSequence(payload), "Extracted sequence must match input sequence");
    }

    @Test
    @DisplayName("Payload corruption must be detected by CRC32 check")
    void testCorruptionDetection() {
        byte[] payload = PayloadGenerator.generate10KbPayload("queue_001", 1L);
        assertTrue(PayloadGenerator.validatePayload(payload));

        // Corrupt a byte in the middle of payload
        payload[512] = (byte) (payload[512] ^ 0xFF);

        assertFalse(PayloadGenerator.validatePayload(payload), "Corrupted payload must fail validation");
    }
}
