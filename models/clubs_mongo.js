const mongoose = require("mongoose");
const localConnection = require("../mongodb"); 
const getNextSequence = require("../utils/getNextSequence");
const clubsSchema = new mongoose.Schema(
  {
    id: {
      type: Number,
      unique: true,
      index: true,
    },
    name: {
      type: String,
      required: true,
      trim: true,
    },

    profile_images: [
      {
        type: String, // store S3 URLs or file paths
      },
    ],

    status: {
      type: Number,
      default: 0, // 0 = inactive, 1 = active (you can define your logic)
    },
            description: {
      type: String,
      default:null,
    },
        total_members:{
      type: Number,
      default: 0,          
    },
    total_posts:{
      type: Number,
      default: 0,          
    },today_posts:{
      type: Number,
      default: 0,          
    },
    total_requirements:{
      type: Number,
      default: 0,           
    },
  },
  {
    timestamps: {
      createdAt: "created_at",
      updatedAt: "updated_at",
    },
    collection: "clubs",
  }
);

clubsSchema.pre("save", async function (next) {
  if (!this.id) {
    this.id = await getNextSequence(localConnection, "clubs");
  }
  console.log("hweadjol")
  // Optional: keep updated_at current on every save
  this.updated_at = new Date();

});
module.exports = localConnection.model("Clubs", clubsSchema);