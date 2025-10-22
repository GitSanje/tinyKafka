import * as fs from 'fs';

import * as crypto from 'crypto';
import { Broker } from './kafka-broker';
import { crc32 } from 'crc';

import path from 'path';
//https://www.architecture-weekly.com/p/how-a-kafka-like-producer-writes

export interface SingleRecord {
  relativeOffset: number;
  timestamp: number;
  payload: Buffer;
}

export interface Segment {
  fileFd: number; // is the open file descriptor for writing to disk.
  filePath: string;
  baseOffset: number;//marks the global offset of the first record in this segment.
  nextOffset: number;
  startPos: number;
}

// Header structure for a batch of messages
//[magic byte][CRC][recordCount][data]

//Magic Byte -> Version of the log format.
//CRC (Cyclic Redundancy Check) -> Detects partial or corrupted writes.
//Record Count -> Number of records in the batch.
//Data -> Actual serialized records.


// Producer sends batch → serialize records → add [magic+CRC+recordCount] header
// → Append to active Segment.log → update Segment.startPos & nextOffset
// → If needed, fsync to disk for durability
// → On restart, check last segment tail:
//    - validate CRC
//    - truncate if partial
// → Roll to new segment if size exceeds maxSegmentBytes


function computeCRC(buf: Buffer): number {
  // // Real Kafka: specialized CRC32C. We'll do MD5 => integer
  // //  // Simplified example: take first 8 chars of MD5 hash and convert to int
  // const md5 = crypto.createHash('md5').update(buf).digest('hex');
  //   // Example hash: "9e107d9d372bb6826bd81d3542a419d6"

  // return parseInt(md5.slice(0, 8), 16);
  //  // Takes first 8 hex chars => "9e107d9d"
  // // Converts to integer => 2653054013
  return crc32(buf);
}

function compressData(buf: Buffer): Buffer {
  return buf; // no-op
}


/* =============================
 * Record → Batch Serialization
 * ============================= */


function buildBatchBuffer(records: SingleRecord[]): Buffer {
  const rawParts: Buffer[] = [];
  for (const r of records) {
    // 1. Build record header for each record
    // [ relativeOffset(4), timestamp(8), payloadLen(4), payload... ]
    const recHeader = Buffer.alloc(4 + 8 + 4);
    recHeader.writeInt32BE(r.relativeOffset, 0);
    recHeader.writeBigInt64BE(BigInt(r.timestamp), 4);
    recHeader.writeInt32BE(r.payload.length, 12);
    rawParts.push(recHeader, r.payload);
  }
  // 2. Merge record into batch
  const rawRecordsBuf = Buffer.concat(rawParts);
  // Compress it
  const compressed = compressData(rawRecordsBuf);

  const recordCount = records.length;
  // 3. Build the batch header
  // [ magic(1) + CRC(8) + recordCount(4) + batchLength(4) + data... ]
  const header = Buffer.alloc(1 + 8 + 4 + 4);
  header.writeUInt8(2, 0); // say magic=2
  header.writeBigInt64BE(0n, 1); // placeholder for CRC
  header.writeInt32BE(recordCount, 9);
  header.writeInt32BE(compressed.length, 13);

 // compute CRC over [recordCount(4) + batchLength(4) + data]
  const rawForCrc = Buffer.concat([header.subarray(9), compressed]);
  const crc = BigInt(computeCRC(rawForCrc));
  header.writeBigInt64BE(crc, 1);

  // 4. Return the buffer containing 
  // batch header and compressed records
  return Buffer.concat([header, compressed]);
}



/* =============================
 * Segmented Partition Log (Commit Log)
 * ============================= */


export class SegmentedPartitionLog {
  private segments: Segment[] = [];
  private activeSegment!: Segment;
  private currentOffset = 0;
  private maxSegmentBytes = 1024 * 5; // 10KB for demo
  private doFsync = false;
  private partitionDir: string;
  private segmentFileName: string;

  constructor(private topic: string, private partitionId: number, private baseDir: string,
    opts?: { maxSegmentBytes?: number; doFsync?: boolean; startBaseOffset?: number }

  ) {
    this.partitionDir = path.join(baseDir, `${topic}-${partitionId}`);
    if (!fs.existsSync(this.partitionDir)) fs.mkdirSync(this.partitionDir, { recursive: true });
    if (opts?.maxSegmentBytes) this.maxSegmentBytes = opts.maxSegmentBytes;
    if (opts?.doFsync !== undefined) this.doFsync = opts.doFsync;
    this.segmentFileName = `${topic}-${partitionId}`;
    // create initial segment if none
    this.createSegment(opts?.startBaseOffset ?? 0);
  }

  public appendBatch(records: SingleRecord[]): number[] {
    if (records.length === 0) return [];
    // ensure space, else roll
    const seg = this.activeSegment;
    const baseOffset = this.currentOffset;
    const batchBuf = buildBatchBuffer(records);

    if (seg.startPos + batchBuf.length > this.maxSegmentBytes) {
      this.rollSegment();
      return this.appendBatch(records); // try again on new segment
    }

    const filePos = seg.startPos;
    fs.writeSync(seg.fileFd, batchBuf, 0, batchBuf.length, filePos);
    if (this.doFsync) fs.fsyncSync(seg.fileFd);

    seg.startPos += batchBuf.length;
    const lastOffset = baseOffset + records.length - 1;
    this.currentOffset = lastOffset + 1;
    seg.nextOffset = this.currentOffset;

    const offsets = Array.from({ length: records.length }, (_, i) => baseOffset + i);
    return offsets;
  }

  public recoverOnStartup(): void {
    if (this.segments.length === 0) return;

    const seg = this.segments[this.segments.length - 1]!; // only last segment
    const fd = seg.fileFd;
    const fileSize = fs.fstatSync(fd).size;
    console.log(`file size of ${this.segmentFileName}: ${fileSize}`);

    let pos = 0;
    let lastGoodOffset = seg.baseOffset!;

    while (pos < fileSize) {
      try {
        // 1. Read batch header
        const headerBuf = Buffer.alloc(17); // [magic(1) + CRC(8) + recordCount(4) + batchLength(4)]
        const bytesRead = fs.readSync(fd!, headerBuf, 0, headerBuf.length, pos);
        if (bytesRead < headerBuf.length) break; // incomplete header, truncate

        const magic = headerBuf.readUInt8(0);
        const crc = headerBuf.readBigInt64BE(1);
        const recordCount = headerBuf.readInt32BE(9);
        const batchLength = headerBuf.readInt32BE(13);


        if (magic !== 2) break; // invalid magic, truncate
        // 2. Read batch data
        const dataBuf = Buffer.alloc(batchLength);
        fs.readSync(fd, dataBuf, 0, batchLength, pos + headerBuf.length);

        const rawForCrc = Buffer.concat([headerBuf.subarray(9), dataBuf]);
        const computedCRC = BigInt(computeCRC(rawForCrc));
        // 3. Verify CRC
       
        if (computedCRC !== crc) {
           console.log(
          `CRC mismatch check → computedCRC=${computedCRC} (0x${computedCRC.toString(16).padStart(16, "0")}), expectedCRC=${crc} (0x${crc.toString(16).padStart(16, "0")})
          on ${this.segmentFileName} at pos ${pos}`
        );

          break; // CRC mismatch, truncate
        }
        // Batch OK, move pos
        pos += headerBuf.length + dataBuf.length;
        lastGoodOffset += recordCount;
      } catch (err) {
        console.error("Recovery error:", err);
        break;
      }
    }

    // 4. Truncate at last good position
    if (pos < fileSize) {
      fs.ftruncateSync(fd!, pos);
      console.log(`Truncated segment ${seg?.filePath} to ${pos} bytes`);
    }

    // 5. Update segment and partition offsets
    seg.startPos = pos;
    seg.nextOffset = lastGoodOffset;
    this.currentOffset = lastGoodOffset;
  }


  private rollSegment(): void {
    fs.closeSync(this.activeSegment.fileFd);
    this.createSegment(this.currentOffset);
  }

  private createSegment(baseOffset: number): void {
    const filePath = path.join(this.partitionDir, `${baseOffset}.log`);
    const fd = fs.openSync(filePath, "a+");
    const seg: Segment = {
      fileFd: fd,
      filePath,
      baseOffset,
      nextOffset: baseOffset,
      startPos: fs.fstatSync(fd).size,
    };
    this.segments.push(seg);
    this.activeSegment = seg;
    this.currentOffset = baseOffset;
  }


  public getNextOffset(): number {
    return this.currentOffset;
  }

  public getSegmentFiles(): string[] {
    return this.segments.map(s => s.filePath);
  }

  // close segments (for graceful shutdown)
  public close(): void {
    for (const s of this.segments) {
      try { fs.closeSync(s.fileFd); } catch (e) { }
    }
  }
}


export class SingleFilePartitionLog {
  private fd: number;
  private nextOffset = 0;

  constructor(filePath: string) {
    // Open the file in append mode
    this.fd = fs.openSync(filePath, 'a+');
  }

  append(messages: Buffer[]): number[] {
    const offsets: number[] = [];
    for (const msg of messages) {
      offsets.push(this.nextOffset);

      const header = Buffer.alloc(8);
      header.writeInt32BE(this.nextOffset, 0);
      header.writeInt32BE(msg.length, 4);

      fs.writeSync(this.fd, header);
      fs.writeSync(this.fd, msg);

      this.nextOffset++;
    }
    return offsets;
  }
}

/* =============================
 * Producer
 * ============================= */
export class Producer {
  private buffer: { key?: Buffer; payload: Buffer }[] = [];
  private batchSize: number;
  private rrCounter = 0;


  constructor(private broker: Broker, opts?: { batchSize?: number }) {
    this.batchSize = opts?.batchSize ?? 10;
  }

  private hashPartition(key: Buffer | undefined, partitions: number): number {
    if (!key) {
      // round-robin
      const p = this.rrCounter % partitions;
      this.rrCounter++;
      return p;
    }
    // Use hash of the key to consistently map the same key to the same partition
    const h = crypto.createHash("md5").update(key).digest("hex");
    const num = parseInt(h.slice(0, 8), 16);
    return num % partitions;
  }

  public send(topic: string, message: string, key?: string) {
    const buf = Buffer.from(message);
    this.buffer.push({ key: key ? Buffer.from(key) : undefined, payload: buf });


    if (this.buffer.length >= this.batchSize) this.flush(topic);
  }


  public flush(topic: string) {
    if (this.buffer.length === 0) return;
    // group messages by partition chosen at flush-time (keyed)
    const meta = this.broker.getTopicMetadata(topic);
    if (!meta) throw new Error("Topic not found on flush");
    const partitions = meta.partitions;

    // Partition-aware grouping
    const grouped = new Map<number, SingleRecord[]>();
    for (let i = 0; i < this.buffer.length; i++) {

      const item = this.buffer[i];
      const partition = this.hashPartition(item?.key, partitions);
      if (!grouped.has(partition)) grouped.set(partition, []);
      const records = grouped.get(partition)!;
      // relativeOffset within batch is index in that partition's batch
      const rec: SingleRecord = {
        relativeOffset: records.length,
        timestamp: Date.now(),
        payload: item?.payload!
      };
      records.push(rec);
    }

    // send each partition's batch separately
    for (const [p, recs] of grouped.entries()) {
      this.broker.send(topic, p, recs);
    }

    this.buffer = [];
  }


}
