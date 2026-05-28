const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");

const postsSchema = new mongoose.Schema(
  {
    id: {
      type: Number,
      unique: true,
      index: true,
    },

    club_id: {
      type: Number,
      required: true,
      index: true,
    },

    user_id: {
      type: Number,
      required: true,
      index: true,
    },

    type: {
      type: String,
      enum: ["update", "requirement"],
      required: true,
      index: true,
    },

    title: {
      type: String,
      trim: true,
      default: null,
      maxlength: 200,
    },

    description: {
      type: String,
      default: null,
      maxlength: 2000,
    },

    images: {
      type: [String],
      validate: [(arr) => arr.length <= 5, "Max 5 images allowed"],
    },

    // 🔹 only for update posts
    like_count: {
      type: Number,
      default: 0,
    },
    views_count: {
      type: Number,
      default: 0,
    },
    // 🔹 only for requirement posts
    interest_count: {
      type: Number,
      default: 0,
    },

    status: {
      type: Number,
      default: 0, // 0 = active, 1 = deleted
      index: true,
    },
    active: {
      type: Number,
      default: 0,
    },
    share_link: {
      type: String,
      default: null,
    },
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "posts",
  },
);

// 🔁 auto increment
postsSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "posts");
  }
  this.updated_at = new Date();
});

// ⚡ indexes for feed
postsSchema.index({ club_id: 1, created_at: -1 });
postsSchema.index({ type: 1, club_id: 1 });

module.exports = localConnection.model("Posts", postsSchema);
