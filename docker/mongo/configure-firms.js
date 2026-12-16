const database = db.getSiblingDB(process.env.MONGO_DATABASE);
const collection = process.env.MONGO_COLLECTION;
const namespace = database.getName() + "." + collection;
function checked(result) {
  if (!result.ok) throw new Error(result.errmsg);
}
const existing = db.getSiblingDB("config").collections.findOne({_id: namespace});
if (!existing || existing.unsplittable) {
  // FIRMS ids are already uniformly distributed SHA-256 digests. A ranged
  // key preserves uniqueness and lets MongoDB target an upsert by _id.
  checked(db.adminCommand({shardCollection: namespace, key: {_id: 1}, unique: true}));
}
const metadata = db.getSiblingDB("config").collections.findOne({_id: namespace});
const chunkCollection = db.getSiblingDB("config").chunks;
if (chunkCollection.countDocuments({uuid: metadata.uuid}) === 1) {
  // An empty or small collection would otherwise stay on one shard.
  const midpoint = "8" + "0".repeat(63);
  const split = db.adminCommand({split: namespace, middle: {_id: midpoint}});
  // A retry can find the split already present if the move was interrupted.
  if (!split.ok && !/boundary|already/i.test(split.errmsg)) checked(split);
}
const chunks = chunkCollection.find({uuid: metadata.uuid}).toArray();
if (chunks.length === 2 && chunks[0].shard === chunks[1].shard) {
  const other = db.adminCommand({listShards: 1}).shards.find(shard => shard._id !== chunks[0].shard);
  checked(db.adminCommand({
    moveChunk: namespace, find: {_id: "f".repeat(64)}, to: other._id
  }));
}
database.getCollection(collection).createIndex({source_product: 1, acq_datetime_utc: -1});
const resource = {db: database.getName(), collection};
for (const [role, actions] of [
  ["firms_ingest", ["find", "insert", "update"]],
  ["firms_spark", ["find", "collStats"]]
]) {
  const privileges = [{resource, actions}];
  if (database.getRole(role)) database.updateRole(role, {privileges, roles: []});
  else database.createRole({role, privileges, roles: []});
  const pwd = process.env[role === "firms_ingest" ? "MONGO_INGEST_PASSWORD" : "MONGO_SPARK_PASSWORD"];
  if (!pwd) throw new Error("Falta configurar la contraseña de " + role);
  const roles = [role];
  if (database.getUser(role)) database.updateUser(role, {pwd, roles});
  else database.createUser({user: role, pwd, roles});
}
printjson({namespace, shardKey: metadata.key,
           chunks: chunkCollection.find({uuid: metadata.uuid}).toArray().map(chunk => chunk.shard)});
