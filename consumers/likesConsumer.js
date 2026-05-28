const { createConsumer } = require("../config/kafka");
const PostLikes = require("../models/postLikes");
const Posts = require("../models/posts");

const BATCH_SIZE = 100;
const MAX_WORKERS = 5;
const FLUSH_INTERVAL = 3000;

let buffer = [];
let activeWorkers = 0;

// 🔥 PROCESS ONE BATCH
const processBatch = async (batchData) => {
  console.log(`🔥 Worker processing ${batchData.length} events`);

  try {
    // 🔹 Step 1: unique post_ids
    const postIds = [...new Set(batchData.map((b) => Number(b.post_id)))];

    // 🔥 Step 2: aggregate counts (source of truth)
    const counts = await PostLikes.aggregate([
      { $match: { post_id: { $in: postIds } } },
      {
        $group: {
          _id: "$post_id",
          count: { $sum: 1 },
        },
      },
    ]);

    // 🔹 Step 3: map
    const countMap = {};
    counts.forEach((c) => {
      countMap[c._id] = c.count;
    });

    // 🔥 Step 4: bulk update
    const bulkOps = postIds.map((post_id) => ({
      updateOne: {
        filter: { id: post_id },
        update: {
          $set: {
            like_count: countMap[post_id] || 0,
          },
        },
      },
    }));

    if (bulkOps.length > 0) {
      await Posts.bulkWrite(bulkOps);
    }
  } catch (err) {
    console.error("❌ Worker error:", err);
  }
};

// 🔥 WORKER DISPATCHER
const tryProcess = () => {
  if (activeWorkers >= MAX_WORKERS) return;
  if (buffer.length < BATCH_SIZE) return;

  const batchData = buffer.splice(0, BATCH_SIZE);

  activeWorkers++;

  processBatch(batchData)
    .catch(console.error)
    .finally(() => {
      activeWorkers--;
      setImmediate(tryProcess); // 🔥 keep draining buffer
    });
};

// 🔥 CONSUMER

const run = async () => {
  const consumer = await createConsumer("likes-group");

  await consumer.subscribe({ topic: "post_likes" });

  await consumer.run({
    autoCommit: true,

    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        buffer.push(data);

        // 🔥 trigger async processing (non-blocking)
        setImmediate(tryProcess);
      } catch (err) {
        console.error("❌ Parse error:", err);
      }
    },
  });

  // 🔥 periodic flush (low traffic)
  setInterval(() => {
    if (buffer.length > 0 && activeWorkers < MAX_WORKERS) {
      const batchData = buffer.splice(0, buffer.length);

      activeWorkers++;

      processBatch(batchData)
        .catch(console.error)
        .finally(() => activeWorkers--);
    }
  }, FLUSH_INTERVAL);
};

module.exports = run;
