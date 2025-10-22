export interface TopicConfig {
  partitions?: number;
}

export interface BrokerConfig {
  dataDir: string;
  default: {
    partitions: number;
    maxSegmentBytes: number;
    doFsync?: boolean;
  };
  topics?: { [topic: string]: TopicConfig };
}