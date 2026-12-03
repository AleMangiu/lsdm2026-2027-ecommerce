// Run on mongos after the bulk load: wait until the balancer considers ecommerce_db.reviews
// balanced, then STOP the balancer so that chunk migrations cannot disturb the measurements.
// (init-sharded.js re-enables it before the next load.)
const ns = 'ecommerce_db.reviews';
const t0 = Date.now();
while (true) {
  const st = db.adminCommand({ balancerCollectionStatus: ns });
  if (st.ok === 1 && st.balancerCompliant) { print('balancer compliant for ' + ns); break; }
  if (Date.now() - t0 > 15 * 60 * 1000) { print('WARNING: still not compliant after 15 min: ' + tojson(st)); break; }
  print('waiting for balancer... ' + tojson(st.firstComplianceViolation || st));
  sleep(10000);
}
sh.stopBalancer();
print('balancer stopped for the measurement phase');
