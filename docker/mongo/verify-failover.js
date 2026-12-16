// Run on the local cluster only. Leave the FIRMS collection untouched.
const scratchName = "firms_failover_" + Date.now();
const scratch = db.getSiblingDB(scratchName);
const probe = scratch.events;
const writeConcern = {w: "majority", j: true, wtimeout: 15000};
const admin = db.getSiblingDB("admin");
const config = db.getSiblingDB("config");
const user = encodeURIComponent(process.env.MONGO_ROOT_USER);
const password = encodeURIComponent(process.env.MONGO_ROOT_PASSWORD);

function requireOk(result) {
  if (!result.ok) throw new Error(result.errmsg);
}

function upsertRange(start, end) {
  const operations = Array.from({length: end - start}, (_, index) => {
    const id = start + index;
    return {updateOne: {filter: {_id: id}, update: {$setOnInsert: {attempt: id}}, upsert: true}};
  });
  return probe.bulkWrite(operations, {ordered: false, writeConcern}).upsertedCount;
}

try {
  const before = upsertRange(0, 200);
  const owner = config.databases.findOne({_id: scratchName}).primary;
  const shard = admin.runCommand({listShards: 1}).shards.find(item => item._id === owner);
  const [replica, seeds] = shard.host.split("/");
  const connection = new Mongo(
    `mongodb://${user}:${password}@${seeds}/admin?replicaSet=${replica}&readPreference=primary&serverSelectionTimeoutMS=15000`
  );
  const shardAdmin = connection.getDB("admin");
  const previous = shardAdmin.runCommand({hello: 1}).primary;
  if (!previous) throw new Error("No hay primario inicial");
  const startedAt = Date.now();
  try {
    requireOk(shardAdmin.runCommand({replSetStepDown: 30, secondaryCatchUpPeriodSecs: 10}));
  } catch (error) {
    if (!["MongoNetworkError", "MongoNetworkTimeoutError"].includes(error.name)) throw error;
  }
  let elected;
  while (Date.now() - startedAt < 60000) {
    try {
      elected = shardAdmin.runCommand({hello: 1}).primary;
      if (elected && elected !== previous) break;
    } catch (error) {
      if (!["MongoNetworkError", "MongoServerSelectionError"].includes(error.name)) throw error;
    }
    sleep(1000);
  }
  if (!elected || elected === previous) throw new Error("No se observó un nuevo primario");
  const recoverySeconds = (Date.now() - startedAt) / 1000;
  const after = upsertRange(0, 400);
  const ids = probe.find({}, {_id: 1}).sort({_id: 1}).toArray();
  if (before !== 200 || after !== 200 || ids.length !== 400 || ids.some((doc, index) => doc._id !== index)) {
    throw new Error("El resultado contiene escrituras perdidas o duplicadas");
  }
  printjson({shard: owner, previous, elected, recoverySeconds, before, after, verified: ids.length});
} finally {
  requireOk(scratch.dropDatabase(writeConcern));
}
