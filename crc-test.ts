import crypto from "crypto";
import { crc32 } from 'crc';
import fs from "fs";

/**
 * Compute CRC32 of a given buffer.
 * This mimics Kafka's CRC check (simplified).
 */
function computeCRC(buf:Buffer): number {
  // buffer-crc32 returns a Buffer, so convert to unsigned 32-bit integer
  const crcBuf = crc32(buf);
  return crcBuf
}

/**
 * Build a "batch" buffer (header + payload + CRC)
 */
export function buildBatchBuffer(recordCount: number, payload:  Buffer): Buffer {
  const header = Buffer.alloc(1 + 8 + 4); // [magic(1) + CRC(8) + recordCount(4)]
  header.writeUInt8(2, 0); // magic
  header.writeBigInt64BE(0n, 1); // placeholder CRC
  header.writeInt32BE(recordCount, 9);

  const partial = Buffer.concat([header, payload]);
  const rawForCrc = partial.subarray(9); // [recordCount + payload]

  const crcNum = computeCRC(rawForCrc);
  const crcBig = BigInt(crcNum);
  header.writeBigInt64BE(crcBig, 1);

  const final = Buffer.concat([header, payload as Buffer]);
  return final;
}


/**
 * Read and verify a batch buffer.
 */
function verifyBatchBuffer(buf:Buffer) {
  const header = buf.subarray(0, 13);
  const magic = header.readUInt8(0);
  const expectedCRC = header.readBigInt64BE(1);
  const recordCount = header.readInt32BE(9);
  const payload = buf.subarray(13);

  const rawForCrc = Buffer.concat([header.subarray(9, 13), payload]);
  const computedCRC = BigInt(computeCRC(rawForCrc));

  console.log("------ CRC CHECK ------");
  console.log(`Magic: ${magic}`);
  console.log(`Record Count: ${recordCount}`);
  console.log(
    `Computed CRC = ${computedCRC} (0x${computedCRC
      .toString(16)
      .padStart(8, "0")})`
  );
  console.log(
    `Expected CRC = ${expectedCRC} (0x${expectedCRC
      .toString(16)
      .padStart(8, "0")})`
  );

  if (computedCRC !== expectedCRC) {
    console.log("❌ CRC mismatch!");
  } else {
    console.log("✅ CRC matched successfully!");
  }
}

/**
 * Run test
 */
function runTest() {
  const payload = Buffer.from("Hello, this is Kafka batch test!", "utf8");
  const recordCount = 1;

  const batch = buildBatchBuffer(recordCount, payload);

  // Optionally save to file
  fs.writeFileSync("test-batch.bin", batch);

  // Read back and verify
  const readBuf = fs.readFileSync("test-batch.bin");
  verifyBatchBuffer(readBuf);
}

// Run
runTest();
