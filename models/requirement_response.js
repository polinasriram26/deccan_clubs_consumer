const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");

const requirementResponseSchema = new mongoose.Schema(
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
    club_id: {
      type: Number,
      index: true,
      default:0,
    },

    user_id: {
      type: Number,
      required: true,
      index: true,
    },

    status: {
      type: Number,
      default: 0, // 0 = interested, 1 = removed (optional for future)
      index: true,
    },
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "requirement_responses",
  }
);

requirementResponseSchema.index(
  { post_id: 1, user_id: 1 },
  { unique: true }
);
requirementResponseSchema.index({ post_id: 1, status: 1 });
requirementResponseSchema.index({ user_id: 1, status: 1 });

requirementResponseSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "requirement_responses");
  }
  this.updated_at = new Date();
});

module.exports = localConnection.model("RequirementResponses",requirementResponseSchema);