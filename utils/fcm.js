const admin = require("../firebase");

const sendPushNotification = async (tokens, payload) => {
  if (!tokens.length) return;
   console.log(payload,payload.body,payload.data.title,payload.data.post_id,payload.data.club_id )
  const message = {
      tokens,
      webpush: {
        headers: { Urgency: "high" },
        data: {
          post_title: payload.data.title,
          post_content:payload.body,
          // notificationId: String(notificationId),
          type: payload.data.type,
          type_id: String(payload.data.post_id || ""),
          club_id:String(payload.data.club_id || "")
          // click_action: payloaddata.click_action || "/",
          // post_title:data.post_title,
        }
      },
      data: {
        // notificationId: String(notificationId),
        post_title: payload.data.title,
          post_content:payload.body,
          // notificationId: String(notificationId),
          type: payload.data.type,
          type_id: String(payload.data.post_id || ""),
          club_id:String(payload.data.club_id || "")
      }
    };
  try {
    const response = await admin.messaging().sendEachForMulticast(message);
    console.log("response",response);
    console.log("✅ FCM sent:", response.successCount);
  } catch (err) {
    console.error("❌ FCM error:", err);
  }
};

module.exports = { sendPushNotification };