async function getNextSequence(db, collectionName) {
  const result = await db.collection("counters").findOneAndUpdate(
    { _id: collectionName },
    { $inc: { seq: 1 } },
    {
      upsert: true,               // create if not exists
      returnDocument: "after"
    }
  )
  return result.seq
}

module.exports = getNextSequence