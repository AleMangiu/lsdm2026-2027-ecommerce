// Usage (from repo root):
//   docker compose -f docker/docker-compose.single.yml exec -T [-e RESET=1] mongo-single \
//     mongosh --nodb --quiet /scripts/init-single.js
load('/scripts/common.js');

initReplicaSet('mongo-single:27017', 'rs0', false);
const conn = connect('mongodb://mongo-single:27017/?directConnection=true', 'mongo-single');
setupSchema(conn, false);
print('Single-node baseline ready.');
