

### View the file

You can inspect the file with:

```bash
# Hex view
hexdump -C ./data/partition-0-0.log

# Or just see raw content (may be unreadable for binary)
cat ./data/partition-0-0.log
```


## 2️⃣ How the log is structured

From your code:

* Each **batch**:

```
[magic byte][CRC][recordCount][batchLenght][record headers + payloads]
```

* Each **record header**:

```
[relativeOffset(4)][timestamp(8)][payloadLength(4)][payload]
```

So in hex:

* Magic byte → `1 byte`
* CRC → `8 bytes`
* RecordCount → `4 bytes`
* BatchLenght → `4 bytes`
* Record headers/payload → variable

---

## 3️⃣ How to simulate a crash

You want to test the **`recoverOnStartup`** logic (truncate partial batch). You can simulate a crash in several ways:

### a) Write partial batch manually

1. Append a batch normally:

```ts
producer.send("message1");
producer.flush();
```

2. Then **truncate the file manually** to simulate a crash mid-write:

```bash
# Truncate last 10 bytes (simulate incomplete batch)
truncate -s -10 ./data/partition-0-0.log
```

3. Restart your broker:

```ts
const log = new SegmentedPartitionLog(0, './data');
log.recoverOnStartup();
```

* It should detect the corrupted batch and truncate it automatically.

---

### b) Crash during `fs.writeSync`

You can also simulate **Node.js crash** in the middle of writing:

```ts
const batchBuf = buildBatchBuffer(records);

// Write only partially
const seg = this.activeSegment;
fs.writeSync(seg.fileFd, batchBuf, 0, batchBuf.length - 10, seg.startPos);

// Process exits abruptly
process.exit(1);
```

* When you restart and call `recoverOnStartup()`, it will detect CRC mismatch / incomplete header and truncate the corrupted bytes.

---

### c) Manual corruption

1. Open the log file in a hex editor (like `hexedit ./data/partition-0-0.log`)
2. Change some bytes in the **CRC** or **recordCount**
3. Restart your system and call `recoverOnStartup()`

* Your code will detect CRC mismatch and truncate the corrupted part.

---

## 4️⃣ Summary

* `.log` files **can be viewed** but mostly binary. Use `hexdump -C` or a hex editor.
* You can **simulate crashes** by:

  * Truncating the file mid-batch (`truncate -s -N file.log`)
  * Writing only partial batch in code and exiting
  * Manually corrupting bytes in a hex editor


###  CRC  Mismatch Issue
```js
    const remaining = fileSize - (pos + headerBuf.length);
    const dataBuf = Buffer.alloc(remaining);
    fs.readSync(fd!, dataBuf, 0, remaining, pos + headerBuf.length);
  ```
 
### 1️⃣ Setup

Suppose you have a segment file with **two batches**:

| Batch | Header Size | Data Size | Total Size |
| ----- | ----------- | --------- | ---------- |
| 1     | 13 bytes    | 20 bytes  | 33 bytes   |
| 2     | 13 bytes    | 30 bytes  | 43 bytes   |

**Total file size:** `33 + 43 = 76 bytes`

---

### 2️⃣ Your code behavior

You are at **position of first batch (pos = 0)**:

```ts
const remaining = fileSize - (pos + headerBuf.length);
const dataBuf = Buffer.alloc(remaining);
fs.readSync(fd!, dataBuf, 0, remaining, pos + headerBuf.length);
```

* `headerBuf.length = 13` (header of batch 1)
* `remaining = 76 - (0 + 13) = 63 bytes`

You read **63 bytes** for batch 1.

✅ But batch 1 only has **20 bytes of data**, not 63.

The remaining 43 bytes are actually **batch 2**.

---

### 3️⃣ What happens when computing CRC

```ts
const rawForCrc = Buffer.concat([recordCountBytes, dataBuf]);
const computedCRC = BigInt(computeCRC(rawForCrc));
```

* `dataBuf` now contains:

  * 20 bytes of **batch 1 data** ✅
  * 43 bytes of **batch 2 data** ❌

* The CRC is now computed **over extra bytes** that were never part of batch 1.

→ `computedCRC` ≠ `expectedCRC`

⚠️ This is exactly why you see the mismatch:

```
computedCRC=531747410
expectedCRC=3914704478
```

---

### 4️⃣ Real Kafka approach

Kafka solves this by storing **batch length** in the header:

```
[magic(1)][CRC(4)][batchLength(4)][recordCount(4)][data...]
```

* `batchLength` = length of `data` (not total file)
* On recovery:

```ts
const dataBuf = Buffer.alloc(batchLength);
fs.readSync(fd, dataBuf, 0, batchLength, pos + headerBuf.length);
```

* You read **exactly the batch data**, no extra bytes
* CRC verification succeeds.

---

### 5️⃣ Summary

* **Your current code reads “everything until EOF”**
* If multiple batches exist, or if last batch is partial, you read **extra or incomplete bytes**
* CRC computed on wrong data → mismatch

**Key takeaway:** You **must know the batch length** to read exactly the right number of bytes for CRC validation.

---

