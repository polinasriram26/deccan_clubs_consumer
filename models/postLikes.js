const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");
const postLikesSchema = new mongoose.Schema(
  {
    id: {
      type: Number,
      unique: true,
      index: true,
    },
    post_id: {
      type: Number,
      required: true,
      index: true,
    },

    user_id: {
      type: Number,
      required: true,
      index: true,
    },
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection:"post_likes",
  }
);

// 🚀 prevent duplicate likes
postLikesSchema.index(
  { post_id: 1, user_id: 1 },
  { unique: true }
);

// ⚡ performance index
postLikesSchema.index({ user_id: 1, post_id: 1 });
postLikesSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "post_likes");
  }
  this.updated_at = new Date();
});
module.exports = localConnection.model("PostLikes", postLikesSchema);