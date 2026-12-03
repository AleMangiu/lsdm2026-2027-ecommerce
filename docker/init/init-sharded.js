// Usage (from repo root), run inside the configsvr container (it has mongosh
// and sees every node on the compose network):
//   docker compose -f docker/docker-compose.sharded.yml exec -T [-e RESET=1] configsvr \
//     mongosh --nodb --quiet /scripts/init-sharded.js
load('/scripts/common.js');

// (1) replica sets: config server + 3 shards
initReplicaSet('configsvr:27019', 'cfgRS', true);
for (const i of [1, 2, 3]) initReplicaSet('shard' + i + ':27018', 'shard' + i + 'RS', false);

// (2) router: wait until mongos is up (it retries until the config RS exists), then add shards
const mongos = connect('mongodb://mongos:27017/', 'mongos');
const admin = mongos.getDB('admin');
const existing = admin.runCommand({ listShards: 1 }).shards.map(s => s._id);
for (const i of [1, 2, 3]) {
  const id = 'shard' + i + 'RS';
  if (existing.includes(id)) { print('Shard ' + id + ' already added'); continue; }
  try { printjson(admin.runCommand({ addShard: id + '/shard' + i + ':27018', name: id })); }
  catch (e) { print('addShard ' + id + ': ' + e.message); }
}

// balancer ON during loading (settle-balancer.js turns it off before the measurements)
try { admin.runCommand({ balancerStart: 1 }); } catch (e) { print('balancerStart: ' + e.message); }

// (3)-(5) enableSharding, shardCollection on { parent_asin: 'hashed' }, indexes
setupSchema(mongos, true);

// verification (same information as sh.status())
print('Shards:');
printjson(admin.runCommand({ listShards: 1 }).shards.map(s => ({ id: s._id, host: s.host, state: s.state })));
const coll = mongos.getDB('config').collections.findOne({ _id: DB_NAME + '.reviews' });
if (coll) {
  print('Chunks of ' + DB_NAME + '.reviews per shard:');
  printjson(mongos.getDB('config').chunks.aggregate([
    { $match: { uuid: coll.uuid } }, { $group: { _id: '$shard', chunks: { $sum: 1 } } }, { $sort: { _id: 1 } }
  ]).toArray());
}
print('Sharded cluster ready.');
