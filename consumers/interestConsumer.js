const { createConsumer } = require("../config/kafka");
const RequirementResponses = require("../models/requirement_response");
const Posts = require("../models/posts");
const { getProducer } = require("../config/kafka");
const localConnection = require("../mongodb");
const UserDetails = require("../models/user_details");

const BATCH_SIZE = 100;
const MAX_CONCURRENT_BATCHES = 5;

let buffer = [];
let activeWorkers = 0;

// 🔥 PROCESS ONE BATCH
const processBatch = async (batchData) => {
  try {
    const postIds = [...new Set(batchData.map(b => Number(b.post_id)))];
    console.log("postIds",postIds);
    const validPosts = await Posts.find({
      id: { $in: postIds },
      status: 0,
      type: "requirement",
      created_at: {
        $gte: new Date(Date.now() - 7 * 24 * 60 * 60 * 1000),
      },
    }).select("id user_id"); // 🔥 include owner
   console.log("validPosts",validPosts);
    const postOwnerMap = {};
    validPosts.forEach(p => {
      postOwnerMap[p.id] = p.user_id;
    });
   console.log("postOwnerMap",postOwnerMap);
    const validPostSet = new Set(validPosts.map(p => p.id));

    const validBatch = batchData.filter(b =>
      validPostSet.has(Number(b.post_id))
    );
    console.log("validBatch",validBatch);
    
    if (!validBatch.length) return;

    // 🔥 insertMany (dedupe)
    let insertedDocs = [];
    const prepareBatchWithIds = async (batch) => {
      const counter = await localConnection.db
        .collection("counters")
        .findOneAndUpdate(
          { _id: "requirement_responses" },
          { $inc: { seq: batch.length } },
          { upsert: true, returnDocument: "after" },
        );

      let startSeq = counter.seq - batch.length + 1;

      return batch.map((doc, index) => ({
        ...doc,
        id: startSeq + index,
      }));
    };
    
    const batchWithIds = await prepareBatchWithIds(validBatch);
    console.log("batchWithIds",batchWithIds)
    try {
      insertedDocs = await RequirementResponses.insertMany(batchWithIds, {
        ordered: false,
      });
      console.log("insertedDocs",insertedDocs)
    } catch (err) {
      console.error("❌ insertMany error:", err);
      insertedDocs = err.insertedDocs || [];
    }

    if (!insertedDocs.length) return;
  const requirementMap = {};

for (const b of validBatch) {
  requirementMap[`${b.post_id}-${b.user_id}`] = b.requirement;
}

const userRequirementsMap = {};

for (const doc of insertedDocs) {
  const key = `${doc.post_id}-${doc.user_id}`;
  const requirements = requirementMap[key];

  if (!requirements || !Array.isArray(requirements)) continue;

  const user_id = Number(doc.user_id);

  if (!userRequirementsMap[user_id]) {
    userRequirementsMap[user_id] = new Set();
  }

  for (const r of requirements) {
    const normalized = r.trim().toLowerCase();
    if (!normalized) continue;

    userRequirementsMap[user_id].add(normalized);
  }
}

console.log("userRequirementsMap", userRequirementsMap);

const userRequirementOps = Object.entries(userRequirementsMap).map(
  ([user_id, requirementsSet]) => ({
    updateOne: {
      filter: { user_id: Number(user_id) },
      update: {
        $addToSet: {
          requirements: { $each: Array.from(requirementsSet) },
        },
        $setOnInsert: {
          user_id: Number(user_id),
        },
      },
      upsert: true,
    },
  })
);
console.log("userRequirementOps",userRequirementOps)
if (userRequirementOps.length) {
  await UserDetails.bulkWrite(userRequirementOps);
}
    // ===============================
    // 🔥 SEND NOTIFICATION EVENTS
    // ===============================
    const producer = await getProducer();

    const notificationMessages = [];

    for (const doc of insertedDocs) {
      const post_id = doc.post_id;
      const sender_id = doc.user_id;
      const receiver_id = postOwnerMap[post_id];
      const club_id = doc.club_id;

      // ❌ skip self notification
      if (!receiver_id || receiver_id === sender_id) continue;

      notificationMessages.push({
        key: `${post_id}-${receiver_id}`,
        value: JSON.stringify({
          type: "interest",
          post_id,
          sender_id,
          receiver_id,
          club_id,
          timestamp: Date.now(),
        }),
      });
    }
    console.log("notificationMessages", notificationMessages);
    if (notificationMessages.length > 0) {
      await producer.send({
        topic: "notifications",
        messages: notificationMessages,
      });
    }

    // ===============================
    // 🔥 EXISTING COUNT LOGIC
    // ===============================
    const countMap = {};

    for (const doc of insertedDocs) {
      const post_id = doc.post_id;
      countMap[post_id] = (countMap[post_id] || 0) + 1;
    }

    const bulkOps = Object.entries(countMap).map(([post_id, count]) => ({
      updateOne: {
        filter: { id: Number(post_id) },
        update: { $inc: { interest_count: count } },
      },
    }));

    if (bulkOps.length) {
      await Posts.bulkWrite(bulkOps);
    }
  } catch (err) {
    console.error("❌ Worker error:", err);
  }
};

// 🔥 WORKER DISPATCHER
const tryProcess = async () => {
  if (activeWorkers >= MAX_CONCURRENT_BATCHES) return;
  if (buffer.length < BATCH_SIZE) return;

  const batchData = buffer.splice(0, BATCH_SIZE);

  activeWorkers++;

  processBatch(batchData)
    .catch(console.error)
    .finally(() => {
      activeWorkers--;
      setImmediate(tryProcess); // 🔥 non-blocking loop
    });
};

// 🔥 CONSUMER
const run = async () => {
  const consumer = await createConsumer("interest-group");

  await consumer.subscribe({ topic: "requirement_interest" });

  await consumer.run({
    autoCommit: true,

    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        buffer.push(data);

        // 🔥 trigger async processing
        setImmediate(tryProcess);
      } catch (err) {
        console.error("❌ Parse error:", err);
      }
    },
  });

  // 🔥 periodic flush (low traffic safety)
  setInterval(() => {
    if (buffer.length > 0 && activeWorkers < MAX_CONCURRENT_BATCHES) {
      const batchData = buffer.splice(0, buffer.length);
     console.log("interval running")
      activeWorkers++;

      processBatch(batchData)
        .catch(console.error)
        .finally(() => activeWorkers--);
    }
  }, 3000);
};

module.exports = run;
