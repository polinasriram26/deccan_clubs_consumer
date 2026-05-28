const { createConsumer } = require("../config/kafka");
const { pool } = require("../config/mysql");
const Club = require("../models/clubs_mongo");
const Notifications = require("../models/notifications");
const { sendPushNotification } = require("../utils/fcm");
const UserDetails = require("../models/user_details");
const Posts = require("../models/posts");
const ClubMembers = require("../models/club_members");

const BATCH_SIZE = 50;
const MAX_WORKERS = 5;
const FLUSH_INTERVAL = 3000;

const TOKEN_CHUNK = 100;
const USER_CHUNK = 500;

let buffer = [];
let activeWorkers = 0;
let workerIdCounter = 0;

// =======================================
// 🔥 PROCESS BATCH
// =======================================
const isToday = (dateStr) => {
  const today = new Date();
  const d = new Date(dateStr);

  return (
    d.getDate() === today.getDate() &&
    d.getMonth() === today.getMonth() &&
    d.getFullYear() === today.getFullYear()
  );
};
const processBatch = async (batchData, workerId) => {
  console.log(`🟢 Worker-${workerId} START | size: ${batchData.length}`);

  try {
    // =======================================
    // 🔹 FILTER ONLY POST_CREATED EVENTS
    // =======================================
    const postEvents = batchData.filter((e) => e.event === "POST_CREATED");

    if (!postEvents.length) return;

    // =======================================
    // 🔹 1. UPDATE COUNTERS (PARALLEL SAFE)
    // =======================================
    const clubUpdates = {};
    const userUpdates = {};
    const requirementUpdated = {};
    const todayClubUpdates = {};

    for (const e of postEvents) {
      clubUpdates[e.club_id] = (clubUpdates[e.club_id] || 0) + 1;
      userUpdates[e.user_id] = (userUpdates[e.user_id] || 0) + 1;
      if (e.type === "requirement") {
        requirementUpdated[e.club_id] = (userUpdates[e.club_id] || 0) + 1;
      }
      if (e.created_at && isToday(e.created_at)) {
        todayClubUpdates[e.club_id] = (todayClubUpdates[e.club_id] || 0) + 1;
      }
    }

    // 🔥 bulk update clubs
    await Promise.all(
      Object.entries(clubUpdates).map(([club_id, count]) =>
        Club.updateOne({ id: club_id }, { $inc: { total_posts: count } }),
      ),
    );
    await Promise.all(
      Object.entries(requirementUpdated).map(([club_id, count]) =>
        Club.updateOne(
          { id: club_id },
          { $inc: { total_requirements: count } },
        ),
      ),
    );
    console.log(todayClubUpdates)
    await Promise.all(
      
  Object.entries(todayClubUpdates).map(([club_id, count]) =>
    Club.updateOne(
      { id: club_id },
      { $inc: { today_posts: count } }
    )
  )
);
  console.log("userUpdates",userUpdates)
    // 🔥 bulk update users
    const userBulkOps = Object.entries(userUpdates).map(([user_id, count]) => ({
      updateOne: {
        filter: { user_id: Number(user_id) },
        update: {
          $inc: { posts_count: count },
          $setOnInsert: {
            user_id: Number(user_id),
          },
        },
        upsert: true,
      },
    }));
    console.log("userBulkOps",userBulkOps)

    if (userBulkOps.length) {
     const result = await UserDetails.bulkWrite(userBulkOps);
     console.log("resu;",result)
    }
     // =======================================
    // 🔥 2. REQUIREMENT NOTIFICATIONS
    // =======================================
    const requirementEvents = postEvents.filter(
      (e) => e.type === "requirement"
    );

    if (requirementEvents.length) {
      const postIds = requirementEvents.map((e) => e.post_id);

      const posts = await Posts.find({ id: { $in: postIds } });

      const postMap = {};
      posts.forEach((p) => (postMap[p.id] = p));

      for (const event of requirementEvents) {
        const post = postMap[event.post_id];
        if (!post || !post.title) continue;

        const title = post.title.trim();
        if (title.length < 3) continue;

        // 🔹 FULLTEXT MATCH (LIMITED)
        const [matchedUsers] = await pool.query(
          `SELECT id 
           FROM endusers
           WHERE MATCH(designation) AGAINST(? IN BOOLEAN MODE)
           LIMIT 1000`,
          [`"${title}"`]
        );
      console.log("matchedUsers",matchedUsers,title)
        if (!matchedUsers.length) continue;

        const candidateIds = matchedUsers.map((u) => u.id);

        // 🔹 FILTER CLUB MEMBERS
        const clubMembers = await ClubMembers.find({
          club_id: event.club_id,
          status: 0,
          blocked_status: 0,
          user_id: { $in: candidateIds },
        }).select("user_id");

        if (!clubMembers.length) continue;

        const finalUserIds = clubMembers
          .map((m) => m.user_id)
          .filter((id) => id !== event.user_id);

        if (!finalUserIds.length) continue;

        // 🔹 FETCH TOKENS
        const tokenMap = {};

        for (let i = 0; i < finalUserIds.length; i += USER_CHUNK) {
          const chunkIds = finalUserIds.slice(i, i + USER_CHUNK);

          const [rows] = await pool.query(
            `SELECT user_id, fcm_token 
             FROM endusersauth 
             WHERE user_id IN (?) AND fcm_token IS NOT NULL`,
            [chunkIds]
          );
           
          rows.forEach((r) => {
            if (!tokenMap[r.user_id]) tokenMap[r.user_id] = [];
            tokenMap[r.user_id].push(r.fcm_token);
          });
        }

         // 🔥 SEND FCM (PARALLEL)
        const sendTasks = [];
        const notifications = [];

        for (const user_id of finalUserIds) {
          const tokens = tokenMap[user_id] || [];
          if (!tokens.length) continue;

          for (let i = 0; i < tokens.length; i += TOKEN_CHUNK) {
            const chunk = tokens.slice(i, i + TOKEN_CHUNK);

            sendTasks.push(() =>
              sendPushNotification(chunk, {
                title: "Role Match Found",
                body: `We found a ${post.title} role opening for you. Apply now`,
                data: {
                  title: "Role Match Found",
                  type: "requirement_match",
                  post_id: String(post.id),
                  club_id: String(post.club_id),
                },
              })
            );
          }

          notifications.push({
            receiver_id: user_id,
            sender_id: event.user_id,
            type: "requirement_match",
            post_id: post.id,
            club_id: post.club_id,
            message: `We found a ${post.title} role opening for you. Apply now`,
            title: "Role Match Found",
            created_at: new Date(),
          });
        }

        // 🔹 Controlled concurrency
        for (let i = 0; i < sendTasks.length; i += MAX_WORKERS) {
          const batch = sendTasks.slice(i, i + MAX_WORKERS);
          await Promise.all(batch.map((fn) => fn()));
        }

         // 🔹 Prevent duplicates
        await Notifications.deleteMany({
          post_id: post.id,
          type: "requirement",
        });

        if (notifications.length) {
          await Notifications.insertMany(notifications);
        }
      }
    }

    console.log(`✅ Worker-${workerId} DONE`);
  } catch (err) {
    console.error(`❌ Worker-${workerId} ERROR:`, err);
  }
};

// =======================================
// 🔥 WORKER DISPATCHER
// =======================================
const tryProcess = () => {
  if (activeWorkers >= MAX_WORKERS) return;
  if (buffer.length < BATCH_SIZE) return;

  const batchData = buffer.splice(0, BATCH_SIZE);

  const workerId = ++workerIdCounter;
  activeWorkers++;

  processBatch(batchData, workerId)
    .catch(console.error)
    .finally(() => {
      activeWorkers--;
      setImmediate(tryProcess);
    });
};

// =======================================
// 🔥 CONSUMER
// =======================================
const run = async () => {
  const consumer = await createConsumer("post-events-group");

  await consumer.subscribe({ topic: "post-events" });

  await consumer.run({
    autoCommit: true,

    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        buffer.push(data);

        setImmediate(tryProcess);
      } catch (err) {
        console.error("❌ Parse error:", err);
      }
    },
  });

  // 🔥 FLUSH (low traffic)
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
