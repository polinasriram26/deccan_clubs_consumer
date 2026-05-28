const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");

const clubMembersSchema = new mongoose.Schema(
 
    {
    id: {
      type: Number,
      unique: true,
      index: true,
    },

    club_id: {
      type: Number,
      ref: "clubs",
      required: true,
      index: true,
    },

    user_id: {
      type: Number,
      ref: "users",
      required: true,
      index: true,
    },

    role: {
      type: String,
      enum: ["member", "admin"],
      default: "member",
    },

    status: {
      type: Number,
      default: 0,            //status =0 joined , status=1 left the club
    },
    blocked_status: {
      type: Number,
      default: 0,           //1=blocked
    },

    joined_at: {
      type: Date,
      default: Date.now,
    },

  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "club_members",
  }
);

clubMembersSchema.index(
  { club_id: 1, user_id: 1 },
  { unique: true }
);

clubMembersSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "club_members");
  }

  this.updated_at = new Date();

});

module.exports = localConnection.model("ClubMembers", clubMembersSchema);