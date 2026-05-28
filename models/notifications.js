const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");

const notificationSchema = new mongoose.Schema(
  {
    id:{
        type:Number,
        required:false,
    },
    receiver_id: { type: Number, required: true, index: true },
    sender_id: { type: Number, required: true },
    
    type: {
      type: String,
      enum: ["interest", "like", "comment","join_club_engagement","sign_up_engagement","requirement_match"],
      required: true,
    },

    post_id: { type: Number, required: true },
    club_id: {
      type: Number,
      index: true,
      default:0,
    },
    // 🔥 message snapshot (avoid joins)
    message: { type: String,Default:null },
    title: { type: String ,Default:null},
    // 🔥 grouping support (future)
    meta: {
      count: { type: Number, default: 1 }, // for batching
      users: [{ type: Number }], // user_ids involved
    },

    is_read: { type: Boolean, default: false },
    
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "notifications",
  }
  
);

// 🔥 indexes
notificationSchema.index({ receiver_id: 1, created_at: -1 });
notificationSchema.index({ post_id: 1 });

notificationSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "notifications");
  }
  this.updated_at = new Date();
});

module.exports = localConnection.model("Notifications", notificationSchema);