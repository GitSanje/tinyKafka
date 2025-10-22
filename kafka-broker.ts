import { SegmentedPartitionLog, type SingleRecord } from "./kafka-producer";
import * as fs from 'fs';
import type { BrokerConfig } from "./types";



/* =============================
 * Broker
 * ============================= */
export class Broker {
    private logs = new Map<string, SegmentedPartitionLog[]>(); // topic -> partitions[]
   private config: BrokerConfig;

    constructor(config: BrokerConfig) {
    this.config = config;
    if (!fs.existsSync(this.config.dataDir)) fs.mkdirSync(this.config.dataDir, { recursive: true });
    // Create any predeclared topics
    if (this.config.topics) {
      for (const t of Object.keys(this.config.topics)) {
        const cfg = this.config.topics[t] || {};
        this.createTopic(t, cfg.partitions ?? this.config.default.partitions);
      }
    }
  }
    public createTopic(topic: string, partitions: number): void {
    if (this.logs.has(topic)) {
      const existing = this.logs.get(topic)!;
      if (existing.length >= partitions) return; // already ok or larger
    }

    const arr: SegmentedPartitionLog[] = [];
    for (let pid = 0; pid < partitions; pid++) {
      const pLog = new SegmentedPartitionLog(topic, pid, this.config.dataDir, {
        maxSegmentBytes: this.config.default.maxSegmentBytes,
        doFsync: !!this.config.default.doFsync
      });
      // recover if file existed
      pLog.recoverOnStartup();
      arr.push(pLog);
    }
    this.logs.set(topic, arr);
    console.log(`Topic "${topic}" created with ${partitions} partitions`);
  }
  public listTopics(): string[] {
    return Array.from(this.logs.keys());
  }
  public getTopicMetadata(topic: string) {
    const parts = this.logs.get(topic);
    if (!parts) return null;
    return {
      topic,
      partitions: parts.length,
      offsets: parts.map(p => p.getNextOffset())
    };
  }

// producer-facing API: produce to a specific topic and partition
  public send(topic: string, partition: number, records: SingleRecord[]): number[] {
    const parts = this.logs.get(topic);
    if (!parts) throw new Error(`Topic ${topic} does not exist`);
    if (partition < 0 || partition >= parts.length) throw new Error(`Invalid partition ${partition}`);
    const log = parts[partition];
    const offsets = log?.appendBatch(records);
    console.log(`[BROKER] appended ${records.length} records to ${topic}-${partition} offsets ${offsets?.join(",")}`);
    return offsets!;
  }

   // convenience: choose a partition and send
    public produce(topic: string, records: SingleRecord[], partitioner?: (topic: string, key?: Buffer) => number): number[] {
      const parts = this.logs.get(topic);
      if (!parts) throw new Error(`Topic ${topic} missing`);
      // for simplicity, partitioner determines single partition for entire batch
      const partition = partitioner ? partitioner(topic) : Math.floor(Math.random() * parts.length);
      return this.send(topic, partition, records);
    }
  
    public shutdown(): void {
      for (const arr of this.logs.values()) {
        for (const p of arr) p.close();
      }
    }
}

