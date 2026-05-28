const mongoose = require("mongoose");
const localConnection = require("../mongodb");
const getNextSequence = require("../utils/getNextSequence");

const UserDetailsSchema = new mongoose.Schema(
  {
    id: {
      type: Number,
      unique: true,
      index: true,
    },
    user_id: {
      type: Number,
      required: true,
      unique:true,
      index: true,
    },

    posts_count: {
      type: Number,
      default:0,
    },
   
    service_offerings: {
      type: [String],
      default:[],
    },

    requirements: {
      type: [String],
      default:[],
    },
    clubs_joined: {
      type: Number,
      default:0,
    }
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "user_details",
  }
);

UserDetailsSchema.pre("findOneAndUpdate", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "user_details");
  }
  this.updated_at = new Date();
});


module.exports = localConnection.model("UserDetails", UserDetailsSchema);