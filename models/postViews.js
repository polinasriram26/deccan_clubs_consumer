const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");
const postViewsSchema = new mongoose.Schema(
  {
    id: {
      type: Number,
      unique: true,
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
    collection: "post_views",
  }
);

// 🚀 prevent duplicate views
postViewsSchema.index(
  { post_id: 1, user_id: 1 },
  { unique: true }
);

// ⚡ performance
postViewsSchema.index({ user_id: 1, post_id: 1 });
postViewsSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "post_views");
  }
  this.updated_at = new Date();
});

module.exports = localConnection.model("PostViews", postViewsSchema);