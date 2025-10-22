/* =============================
 * Example Usage
 * ============================= */

import path from "path";
import { Broker } from "./kafka-broker";
import { Producer } from "./kafka-producer";
import type { BrokerConfig } from "./types";
import * as fs from "fs";

if (require.main === module) {
  // load config or create default
  const cfgPath = path.join(process.cwd(), "broker-config.json");
  let config: BrokerConfig;
  if (fs.existsSync(cfgPath)) {
    config = JSON.parse(fs.readFileSync(cfgPath, "utf8"));
  } else {
    config = {
      dataDir: "./data",
      default: { partitions: 3, maxSegmentBytes: 512 * 1024, doFsync: false },
      topics: {}
    };
    fs.writeFileSync(cfgPath, JSON.stringify(config, null, 2));
    console.log("Wrote default broker-config.json. Edit it and re-run.");
  }

  const broker = new Broker(config);
  // ensure topic exists
  broker.createTopic("test-topic", config.default.partitions);

  const producer = new Producer(broker, { batchSize: 4 });

  // send messages
  for (let i = 0; i < 12; i++) {
    producer.send("test-topic", `message-${i}`, (i % 2 === 0) ? `key-${i%3}` : undefined);
  }
  

  // show metadata
  console.log("Topics:", broker.listTopics());
  console.log("Metadata:", broker.getTopicMetadata("test-topic"));

  broker.shutdown();
}
