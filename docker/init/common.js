// Shared helpers for init-single.js and init-sharded.js (run with: mongosh --nodb).
// Schema/index definitions live ONLY here, so both architectures get identical indexes.

const DB_NAME = 'ecommerce_db';
const RESET = ['1', 'true', 'yes'].includes(String(process.env.RESET || '').toLowerCase());

function waitFor(fn, what, timeoutMs = 180000) {
  const t0 = Date.now();
  while (true) {
    try { if (fn()) return; } catch (e) { /* not ready yet */ }
    if (Date.now() - t0 > timeoutMs) throw new Error('Timeout waiting for ' + what);
    sleep(1000);
  }
}

function connect(uri, what) {
  let conn = null;
  waitFor(() => { conn = new Mongo(uri); return conn.getDB('admin').runCommand({ ping: 1 }).ok === 1; }, what);
  return conn;
}

// Initiate a single-member replica set (idempotent) and wait until it is PRIMARY.
function initReplicaSet(hostPort, rsName, isConfigServer) {
  const conn = connect('mongodb://' + hostPort + '/?directConnection=true', hostPort);
  const admin = conn.getDB('admin');
  // mongosh THROWS on command errors (e.g. NotYetInitialized), so test it with try/catch
  let initiated = false;
  try { initiated = admin.runCommand({ replSetGetStatus: 1 }).ok === 1; } catch (e) { initiated = false; }
  if (!initiated) {
    const cfg = { _id: rsName, members: [{ _id: 0, host: hostPort }] };
    if (isConfigServer) cfg.configsvr = true;
    printjson(admin.runCommand({ replSetInitiate: cfg }));
  } else {
    print('Replica set ' + rsName + ' already initiated');
  }
  waitFor(() => admin.runCommand({ hello: 1 }).isWritablePrimary === true, rsName + ' PRIMARY');
  print('OK ' + rsName + ' is PRIMARY on ' + hostPort);
}

// Collections + indexes. Identical on single node and on the cluster.
function setupSchema(conn, sharded) {
  const db = conn.getDB(DB_NAME);
  if (RESET) {
    print('RESET=1 -> dropping ' + DB_NAME);
    db.dropDatabase();
  }
  const names = db.getCollectionNames();
  if (!names.includes('products')) db.createCollection('products');
  if (!names.includes('reviews')) db.createCollection('reviews');

  // products: NOT sharded (lives on the primary shard in the cluster)
  db.products.createIndex({ parent_asin: 1 }, { unique: true, name: 'parent_asin_unique' });

  // reviews: hashed index on parent_asin (shard key on the cluster; Q1 and Q3 lookups)
  db.reviews.createIndex({ parent_asin: 'hashed' }, { name: 'parent_asin_hashed' });
  // compound index for Q2: rating has few distinct values, so the planner seeks
  // each rating value and scans only the timestamp window inside it (no COLLSCAN)
  db.reviews.createIndex({ rating: 1, timestamp: 1 }, { name: 'rating_timestamp' });

  if (sharded) {
    const admin = conn.getDB('admin');
    try { admin.runCommand({ enableSharding: DB_NAME }); } catch (e) { print('enableSharding: ' + e.message); }
    try {
      admin.runCommand({ shardCollection: DB_NAME + '.reviews', key: { parent_asin: 'hashed' } });
      print('OK reviews sharded on { parent_asin: "hashed" }');
    } catch (e) {
      print('shardCollection: ' + e.message);   // e.g. already sharded with the same key
    }
  }
  print('Indexes on reviews:');
  printjson(db.reviews.getIndexes().map(i => i.name));
  print('Indexes on products:');
  printjson(db.products.getIndexes().map(i => i.name));
}
