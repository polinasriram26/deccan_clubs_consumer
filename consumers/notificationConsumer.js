const { createConsumer } = require("../config/kafka");
const Notifications = require("../models/notifications");
const { sendPushNotification } = require("../utils/fcm");
const {pool} = require("../config/mysql");
const UserDetails = require("../models/user_details")
const ClubMembers = require("../models/club_members");

const BATCH_SIZE = 50;
const MAX_WORKERS = 5;
const FLUSH_INTERVAL = 3000;

let buffer = [];
let activeWorkers = 0;
let workerIdCounter = 0;

// 🔥 PROCESS ONE BATCH
const processBatch = async (batchData, workerId) => {
  console.log(`🟢 Worker-${workerId} START | size: ${batchData.length}`);

  try {
    // =========================
    // 🔹 1. SAVE NOTIFICATIONS
    // =========================
    console.log("batchData",batchData);
    

    // =========================
    // 🔹 2. FETCH FCM TOKENS
    // =========================
    const userIds = [
  ...new Set(batchData.flatMap(e => [e.receiver_id, e.sender_id]))
];
    const [rows] = await pool.query(
      `SELECT  a.user_id, a.fcm_token ,u.first_name
             FROM endusersauth a
             JOIN endusers u ON a.user_id=u.id
             WHERE a.user_id IN (?) AND a.fcm_token IS NOT NULL`,
      [userIds]
    );
    console.log("userIds",userIds);
    console.log("batchDatabatchData",batchData)
    const docs = batchData.map(event => {
      const sender = rows.find(f => f.user_id === event.sender_id);
      console.log("eventevent",event)
      console.log("club_id",event.club_id);
      return {
      receiver_id: event.receiver_id,
      sender_id: event.sender_id,
      type: event.type,
      post_id: event.post_id,
      club_id:event.club_id,
       message: `${sender?.first_name || "Someone"} showed interest in your post`,
      title: 'Requirement Update', 
      created_at: new Date(),
      }
    });
     
    const inserted = await Notifications.insertMany(docs);
    console.log("inserted",inserted)
   console.log("rows",rows);
    const tokenMap = {};
    rows.forEach(r => {
      if (!tokenMap[r.user_id]) tokenMap[r.user_id] = [];
      tokenMap[r.user_id].push(r.fcm_token);
    });
    console.log("rows type:", typeof rows);
console.log("isArray:", Array.isArray(rows));
    // rows.forEach(r => {

    //     const fcm_token="ewbrerv-SZ6CzkviNZsEp_:APA91bE-HAW4Ej7530plyyvNeRPW_EMpJaPGwRoZM4ScfL9-Vv9v_ysJAExxolYBBMArSd6pG_EkhfNQDSnVmptKVxY8Mq_y7_ogt3OHhJR-l-2EzWzlR60"
    //   if (!tokenMap[r.user_id]) tokenMap[r.user_id] = [];
    //   tokenMap[r.user_id].push(fcm_token);
    // });
    // =========================
    // 🔥 3. GROUP EVENTS PER USER
    // =========================
    console.log("rows",rows)
    const userEventMap = {};


inserted.forEach(doc => {
  if (!userEventMap[doc.receiver_id]) {
    userEventMap[doc.receiver_id] = [];
  }
  userEventMap[doc.receiver_id].push(doc);
});
   console.log("userEventMap",userEventMap)
    // =========================
    // 🔥 4. SEND FCM (PARALLEL)
    // =========================
    await Promise.all(
      Object.entries(userEventMap).map(([user_id, events]) => {
        const tokens = tokenMap[user_id] || [];
        console.log("tokens",tokens)
        if (!tokens.length) return;
        const latest = events[0];
        return sendPushNotification(tokens, {
          title: "Requirement Update",
          body: latest.message,
          data: {
            title: "Requirement Update",
            type: events[0].type,
            post_id: String(events[0].post_id),
            club_id:String(events[0].club_id)
          },
        });
      })
    );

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

      setImmediate(tryProcess); // continue draining
    });
};

const N_BATCH_SIZE = 500;
const TOKEN_CHUNK_SIZE = 100;    
const CONCURRENCY = 5;           

const handleEngagementTrigger = async ({ title, body }) => {
  try {
    console.log("🚀 Engagement Trigger Started");

    // =========================
    // 🔹 1. GET CLUB MEMBER IDS (Mongo)
    // =========================
   const clubMembers = await ClubMembers.distinct("user_id", {
                                                   status: 0
                                                 });
    const excludeIds = clubMembers.length ? clubMembers : [0];

    let offset = 0;
    let hasMore = true;

    while (hasMore) {
      // =========================
      // 🔹 2. FETCH USERS IN BATCH
      // =========================
      const [users] = await pool.query(
        `SELECT id FROM endusers
         WHERE id NOT IN (?)
         LIMIT ? OFFSET ?`,
        [excludeIds, N_BATCH_SIZE, offset]
      );

      if (!users.length) {
        hasMore = false;
        break;
      }

      const userIds = users.map(u => u.id);

      // =========================
      // 🔹 3. FETCH TOKENS
      // =========================
      const [rows] = await pool.query(
        `SELECT user_id, fcm_token 
         FROM endusersauth 
         WHERE user_id IN (?) AND fcm_token IS NOT NULL`,
        [userIds]
      );

      const tokenMap = {};
      rows.forEach(r => {
        if (!tokenMap[r.user_id]) tokenMap[r.user_id] = [];
        tokenMap[r.user_id].push(r.fcm_token);
      });

      // =========================
      // 🔥 4. SEND IN TOKEN CHUNKS
      // =========================
      const sendTasks = [];

      Object.values(tokenMap).forEach(tokens => {
        for (let i = 0; i < tokens.length; i += TOKEN_CHUNK_SIZE) {
          const chunk = tokens.slice(i, i + TOKEN_CHUNK_SIZE);

          sendTasks.push(() =>
            sendPushNotification(chunk, {
              title,
              body,
              data: {
                title,
                type: "join_club_engagement",
                post_id: "",
                club_id: "",
              },
            })
          );
        }
      });

      // =========================
      // 🔥 CONTROLLED CONCURRENCY
      // =========================
      for (let i = 0; i < sendTasks.length; i += CONCURRENCY) {
        const batch = sendTasks.slice(i, i + CONCURRENCY);
        await Promise.all(batch.map(fn => fn()));
      }

      // =========================
      // 🔹 5. SAVE NOTIFICATIONS
      // =========================
      await Notifications.insertMany(
        userIds.map(user_id => ({
          receiver_id: user_id,
          sender_id: 0,
          type: "join_club_engagement",
          post_id: 0,
          club_id: 0,
          message: body,
          title,
          created_at: new Date(),
        }))
      );

      offset += N_BATCH_SIZE;

      console.log(`✅ Processed batch offset: ${offset}`);
    }

    // =========================
    // 🔹 6. ANONYMOUS USERS (SEPARATE FLOW)
    // =========================
    let anonOffset = 0;
    let anonHasMore = true;

    while (anonHasMore) {
      const [anonRows] = await pool.query(
        `SELECT fcm_token
         FROM device_open_counts
         WHERE user_id IS NULL
         AND fcm_token IS NOT NULL
         LIMIT ? OFFSET ?`,
        [N_BATCH_SIZE, anonOffset]
      );

      if (!anonRows.length) {
        anonHasMore = false;
        break;
      }

      const tokens = anonRows.map(r => r.fcm_token);

      for (let i = 0; i < tokens.length; i += TOKEN_CHUNK_SIZE) {
        const chunk = tokens.slice(i, i + TOKEN_CHUNK_SIZE);

        await sendPushNotification(chunk, {
          title,
          body,
          data: {
            title,
            type: "join_club_engagement",
            post_id: "",
            club_id: "",
          },
        });
      }

      anonOffset += N_BATCH_SIZE;
      console.log(`✅ Anonymous batch offset: ${anonOffset}`);
    }

    console.log("🎯 Engagement Completed");

  } catch (err) {
    console.error("❌ Engagement Error:", err);
  }
};
// 🔥 CONSUMER
const run = async () => {
  const consumer = await createConsumer("notification-group");

  await consumer.subscribe({ topic: "notifications" });

  await consumer.run({
    autoCommit: true,

    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        if (data.type === "engagement_trigger") {
          await handleEngagementTrigger(data);
          return;
        }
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