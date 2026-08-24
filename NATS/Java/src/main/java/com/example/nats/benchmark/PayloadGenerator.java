package com.example.nats.benchmark;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.zip.CRC32;

/**
 * Generates and validates realistic structured binary payloads of exactly 10 KB (10,240 bytes).
 * Includes header metadata, sequence numbers, timestamps, filler pattern, and CRC32 checksum.
 */
public final class PayloadGenerator {

    public static final int TARGET_PAYLOAD_SIZE = 10 * 1024; // 10,240 bytes (10KB)
    private static final int MAGIC_HEADER = 0xCAFEBABE;

    private PayloadGenerator() {}

    /**
     * Generates a 10KB payload stamped with the queue name, sequence number, and timestamp.
     *
     * @param queueName Target queue name.
     * @param sequence  Message sequence number.
     * @return Byte array of exactly 10,240 bytes.
     */
    public static byte[] generate10KbPayload(String queueName, long sequence) {
        byte[] queueNameBytes = queueName.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(TARGET_PAYLOAD_SIZE);

        buffer.putInt(MAGIC_HEADER);                    // 4 bytes
        buffer.putLong(sequence);                        // 8 bytes
        buffer.putLong(System.currentTimeMillis());      // 8 bytes
        buffer.putShort((short) queueNameBytes.length);  // 2 bytes
        buffer.put(queueNameBytes);                      // variable (e.g. ~9 bytes)

        int remainingFiller = TARGET_PAYLOAD_SIZE - buffer.position() - 8; // reserve 8 bytes for CRC
        if (remainingFiller > 0) {
            byte[] filler = new byte[remainingFiller];
            // Patterned byte fill for realistic compressibility & inspection
            for (int i = 0; i < remainingFiller; i++) {
                filler[i] = (byte) ((i + sequence) % 251);
            }
            buffer.put(filler);
        }

        // Calculate CRC32 checksum across bytes 0 .. position-1
        CRC32 crc = new CRC32();
        crc.update(buffer.array(), 0, buffer.position());
        buffer.putLong(crc.getValue());

        return buffer.array();
    }

    /**
     * Validates that the payload is exactly 10KB and passes the CRC32 integrity check.
     */
    public static boolean validatePayload(byte[] data) {
        if (data == null || data.length != TARGET_PAYLOAD_SIZE) {
            return false;
        }

        ByteBuffer buffer = ByteBuffer.wrap(data);
        int magic = buffer.getInt();
        if (magic != MAGIC_HEADER) {
            return false;
        }

        long sequence = buffer.getLong();
        long timestamp = buffer.getLong();
        short qNameLen = buffer.getShort();
        if (qNameLen <= 0 || qNameLen > 256) {
            return false;
        }

        byte[] qNameBytes = new byte[qNameLen];
        buffer.get(qNameBytes);

        // Check CRC
        CRC32 crc = new CRC32();
        crc.update(data, 0, TARGET_PAYLOAD_SIZE - 8);
        long expectedCrc = crc.getValue();

        buffer.position(TARGET_PAYLOAD_SIZE - 8);
        long actualCrc = buffer.getLong();

        return expectedCrc == actualCrc;
    }

    /**
     * Extracts the sequence number embedded in the 10KB payload.
     */
    public static long extractSequence(byte[] data) {
        if (data == null || data.length < 12) return -1;
        ByteBuffer buffer = ByteBuffer.wrap(data);
        buffer.getInt(); // skip magic
        return buffer.getLong();
    }
}
