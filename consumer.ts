interface ConsumerState {
  consumerId: string;
  generation: number;
  assignments: number[];   // partitions assigned to this consumer
  lastHeartbeat: number;
  offsets: Map<number, number>; // per-partition offsets
}

interface FetchResult {
  partition: number;
  offset: number;
  message: string;
}

class Consumer {
  private state: ConsumerState;

  constructor(
    private coordinator: GroupCoordinator,
    consumerId: string
  ) {
    this.state = {
      consumerId,
      generation: 0,
      assignments: [],
      lastHeartbeat: Date.now(),
      offsets: new Map()
    };
  }

  // Join the group
  joinGroup(): void {
    this.coordinator.joinGroup(this.state.consumerId);
    this.state.generation = this.coordinator.getGeneration();
    this.state.assignments = this.coordinator.getAssignment(this.state.consumerId);
    
    // Initialize offsets for assigned partitions
    for (const p of this.state.assignments) {
      if (!this.state.offsets.has(p)) this.state.offsets.set(p, 0);
    }

    console.log(`[Consumer ${this.state.consumerId}] Joined group. Assigned partitions:`, this.state.assignments);
  }

  // Leave the group
  leaveGroup(): void {
    this.coordinator.leaveGroup(this.state.consumerId);
    console.log(`[Consumer ${this.state.consumerId}] Left group.`);
  }

  // Send heartbeat
  heartbeat(): void {
    this.coordinator.sendHeartbeat(this.state.consumerId, this.state.generation);
    this.state.lastHeartbeat = Date.now();
  }

  // Poll messages from assigned partitions
  poll(): FetchResult[] {
    const results: FetchResult[] = [];
    for (const partition of this.state.assignments) {
      const offset = this.state.offsets.get(partition) || 0;
      const messages = this.coordinator.fetchPartition(partition, offset); // fetch messages from partition
      for (const msg of messages) {
        results.push({ partition, offset: msg.offset, message: msg.payload.toString() });
        this.state.offsets.set(partition, msg.offset + 1); // advance offset
      }
    }
    return results;
  }

  // Called when rebalance happens
  onRebalance(newAssignments: number[], newGeneration: number): void {
    console.log(`[Consumer ${this.state.consumerId}] Rebalance detected. New partitions:`, newAssignments);
    this.state.assignments = newAssignments;
    this.state.generation = newGeneration;

    // Reset offsets for newly assigned partitions
    for (const p of newAssignments) {
      if (!this.state.offsets.has(p)) this.state.offsets.set(p, 0);
    }
  }
}

class GroupCoordinator {
  private messages: Map<number, SingleRecord[]> = new Map(); // partition -> messages

  fetchPartition(partition: number, offset: number): SingleRecord[] {
    const partitionData = this.messages.get(partition) || [];
    return partitionData.slice(offset);
  }

  // Notify consumer of rebalance
  syncGroup(): void {
    this.assignments.forEach((partitions, consumerId) => {
      const consumer = this.consumers.get(consumerId);
      if (consumer) {
        // For simplicity, assume we have a reference to the consumer instance
        consumer.onRebalance(partitions, this.generation);
      }
    });
  }
}
