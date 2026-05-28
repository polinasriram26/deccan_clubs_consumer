const { createConsumer } = require("../config/kafka");
const PostViews = require("../models/postViews");
const Posts = require("../models/posts");

const BATCH_SIZE = 50;
const MAX_WORKERS = 5;
const FLUSH_INTERVAL = 5000;

let buffer = [];
let activeWorkers = 0;
let workerIdCounter = 0;

// 🔥 PROCESS ONE BATCH
const processBatch = async (batchData, workerId) => {
  console.log(`🟢 Worker-${workerId} START | size: ${batchData.length}`);

  try {
    // 🔹 Step 1: unique post_ids
    const postIds = [...new Set(batchData.map(b => Number(b.post_id)))];

    // 🔹 Step 2: validate posts
    const validPosts = await Posts.find({
      id: { $in: postIds },
      status: 0,
    }).select("id");

    const validSet = new Set(validPosts.map(p => p.id));

    const validBatch = batchData.filter(b =>
      validSet.has(Number(b.post_id))
    );

    if (!validBatch.length) {
      console.log(`⚠️ Worker-${workerId} no valid posts`);
      return;
    }

    // 🔥 Step 3: insertMany (dedupe via unique index)
    let insertedDocs = [];

    try {
      insertedDocs = await PostViews.insertMany(validBatch, {
        ordered: false,
      });
    } catch (err) {
      insertedDocs = err.insertedDocs || [];
    }

    if (!insertedDocs.length) {
      console.log(`⚠️ Worker-${workerId} no new views`);
      return;
    }

    // 🔥 Step 4: group counts
    const countMap = {};

    for (const doc of insertedDocs) {
      const post_id = doc.post_id;
      countMap[post_id] = (countMap[post_id] || 0) + 1;
    }

    // 🔥 Step 5: bulk increment
    const bulkOps = Object.entries(countMap).map(
      ([post_id, count]) => ({
        updateOne: {
          filter: { id: Number(post_id) },
          update: { $inc: { views_count: count } },
        },
      })
    );

    if (bulkOps.length) {
      await Posts.bulkWrite(bulkOps);
    }

    console.log(`✅ Worker-${workerId} DONE`);

  } catch (err) {
    console.error(`❌ Worker-${workerId} ERROR:`, err);
  }
};

// 🔥 WORKER DISPATCHER
const tryProcess = () => {
  if (activeWorkers >= MAX_WORKERS) return;
  if (buffer.length < BATCH_SIZE) return;

  const batchData = buffer.splice(0, BATCH_SIZE);

  const workerId = ++workerIdCounter;

  activeWorkers++;

  console.log(`🚀 Spawn Worker-${workerId} | active: ${activeWorkers}`);

  processBatch(batchData, workerId)
    .catch(console.error)
    .finally(() => {
      activeWorkers--;
      console.log(`🟡 Worker-${workerId} EXIT | active: ${activeWorkers}`);

      setImmediate(tryProcess); // keep draining buffer
    });
};

// 🔥 CONSUMER
const run = async () => {
  const consumer = await createConsumer("views-group");

  await consumer.subscribe({ topic: "post_views" });

  await consumer.run({
    autoCommit: true,

    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        buffer.push(data);

        // 🔥 non-blocking trigger
        setImmediate(tryProcess);

      } catch (err) {
        console.error("❌ Parse error:", err);
      }
    },
  });

  // 🔥 flush remaining (low traffic)
  setInterval(() => {
    if (buffer.length > 0 && activeWorkers < MAX_WORKERS) {
      const batchData = buffer.splice(0, buffer.length);

      const workerId = ++workerIdCounter;
      activeWorkers++;

      processBatch(batchData, workerId)
        .catch(console.error)
        .finally(() => activeWorkers--);
    }
  }, FLUSH_INTERVAL);
};

module.exports = run;