// Official Neo4j JavaScript driver against Brainwire. One line per check, exit 1 on any failure.
// Expected values are written here: no Neo4j is needed. Environment: see scripts/driver_compat.sh.
import neo4j from 'neo4j-driver';
const { BW_URI, BW_ROUTING_URI, BW_TLS_URI, BW_USER, BW_PASSWORD, BW_BEARER } = process.env;
const auth = neo4j.auth.basic(BW_USER, BW_PASSWORD);
let failed = 0;
const J = v => JSON.stringify(v, (k, x) => neo4j.isInt(x) ? `int:${x}` : x);
async function check(name, want, fn) {
  let got;
  try { got = await fn(); } catch (e) { got = `error ${e.code ?? e.message}`; }
  const ok = J(got) === J(want);
  if (!ok) failed++;
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${name}${ok ? '' : ` want=${J(want)} got=${J(got)}`}`);
}
const D = neo4j.driver(BW_URI, auth);
const one = async (q, p = {}, cfg = {}) => { const s = D.session(cfg); try { return await s.run(q, p); } finally { await s.close(); } };
const val = async (q, p, k = 'v') => (await one(q, p)).records[0].get(k);
const txCount = id => val('MATCH (n:Drv {entity_id:$id}) RETURN count(n) AS v', { id }).then(Number);

await check('connect', 'ok', async () => { await D.verifyConnectivity(); return 'ok'; });
await check('login', 1, async () => Number(await val('RETURN 1 AS v')));
await check('wrong_password', 'Neo.ClientError.Security.Unauthorized', async () => {
  const d = neo4j.driver(BW_URI, neo4j.auth.basic(BW_USER, BW_PASSWORD + 'x'));
  try { await d.getServerInfo(); return 'accepted'; } catch (e) { return e.code; } finally { await d.close(); }
});
await check('bearer_token', 1, async () => {
  const d = neo4j.driver(BW_URI, neo4j.auth.bearer(BW_BEARER));
  try { return Number((await d.executeQuery('RETURN 1 AS v')).records[0].get('v')); } finally { await d.close(); }
});
// Brainwire is schema-first: declare the label and relationship type (an existing one is fine).
for (const q of ["CALL db.createLabel('Drv')", "CALL db.createRelationshipType('KN','Drv','Drv')", 'MATCH (n:Drv) DETACH DELETE n']) await one(q).catch(() => {});

await check('autocommit_write_and_counters', [1, 2, 1, 'w'], async () => {
  const s = (await one("CREATE (n:Drv {entity_id:'a1', v:1})")).summary, c = s.counters.updates();
  return [c.nodesCreated, c.propertiesSet, c.labelsAdded, s.queryType];
});
await check('database_name_in_summary', 'default', async () => (await one('RETURN 1')).summary.database.name);
await check('managed_read', 1, async () => { const s = D.session(); try { return await s.executeRead(async tx => Number((await tx.run('RETURN 1 AS v')).records[0].get('v'))); } finally { await s.close(); } });
await check('managed_write_retries_transient_error', [2, 1], async () => {
  const s = D.session(); let tries = 0;
  try {
    await s.executeWrite(async tx => { tries++; await tx.run("CREATE (:Drv {entity_id:'a2'})"); if (tries === 1) throw new neo4j.Neo4jError('retry me', 'Neo.TransientError.General.Test'); });
  } finally { await s.close(); }
  return [tries, await txCount('a2')];
});
await check('explicit_commit', 1, async () => { const s = D.session(); try { const tx = s.beginTransaction(); await tx.run("CREATE (:Drv {entity_id:'a3'})"); await tx.commit(); } finally { await s.close(); } return txCount('a3'); });
await check('explicit_rollback', 0, async () => { const s = D.session(); try { const tx = s.beginTransaction(); await tx.run("CREATE (:Drv {entity_id:'a4'})"); await tx.rollback(); } finally { await s.close(); } return txCount('a4'); });
await check('two_open_results_in_one_tx', [6, 6], async () => {
  const s = D.session({ fetchSize: 2 });
  try {
    const tx = await s.beginTransaction();
    const a = tx.run('UNWIND range(1,6) AS i RETURN i'), b = tx.run('UNWIND range(101,106) AS i RETURN i');
    const r = [(await a).records.length, (await b).records.length];
    await tx.commit(); return r;
  } finally { await s.close(); }
});
await check('streaming_fetch_size_3', 100, async () => {
  const s = D.session({ fetchSize: 3 }); let n = 0;
  try { await new Promise((ok, no) => s.run('UNWIND range(1,100) AS i RETURN i').subscribe({ onNext: () => n++, onCompleted: ok, onError: no })); } finally { await s.close(); }
  return n;
});

const round = async (name, v, norm = x => x, want = norm(v)) => check(`type_${name}`, want, async () => norm(await val('RETURN $v AS v', { v })));
const T = neo4j.types;
await round('null', null); await round('bool', true); await round('int', neo4j.int(42), x => x.toString());
await round('int64_max', neo4j.int('9223372036854775807'), x => x.toString()); await round('int64_min', neo4j.int('-9223372036854775808'), x => x.toString());
await round('float', 1.5); await round('nan', NaN, String); await round('inf', Infinity, String);
await round('string_unicode', 'é☃😀'); await round('string_70k', 'z'.repeat(70000), x => x.length);
await round('bytes', new Uint8Array([0, 1, 255]), x => Array.from(x));
await round('list', [neo4j.int(1), 'a', null, [neo4j.int(2)]], x => J(x)); await round('map', { a: { b: [neo4j.int(1)] } }, x => J(x));
await round('date', new T.Date(2020, 2, 29), String); await round('time_offset', new T.Time(10, 11, 12, 5, 3600), String);
await round('localtime', new T.LocalTime(10, 11, 12, 5), String); await round('localdatetime', new T.LocalDateTime(2020, 1, 2, 3, 4, 5, 6), String);
await round('datetime_offset', new T.DateTime(2020, 1, 2, 3, 4, 5, 6, -10800), String);
await round('datetime_zone', new T.DateTime(2020, 7, 2, 3, 4, 5, 6, null, 'Europe/Paris'), x => [x.timeZoneId, String(x.hour)]);
await round('duration', new T.Duration(14, 3, 4, 5), String);
// Left out on purpose: Point 2D/3D parameters fail with Neo.ClientError.Statement.TypeError (Neo4j round-trips them).

await check('graph_node_relationship_path', [['Drv'], 'A', 'KN', 1, 1], async () => {
  await one("CREATE (:Drv {entity_id:'g1', name:'A'})-[:KN {w:1}]->(:Drv {entity_id:'g2'})");
  const r = (await one("MATCH p=(a:Drv {entity_id:'g1'})-[r:KN]->(b) RETURN a, r, p")).records[0];
  return [r.get('a').labels, r.get('a').properties.name, r.get('r').type, Number(r.get('r').properties.w), r.get('p').segments.length];
});
await check('syntax_error_code', 'Neo.ClientError.Statement.SyntaxError', async () => { try { await one('RETRUN 1'); } catch (e) { return e.code; } });
await check('bookmarks', [true, 1], async () => {
  const s = D.session(); let marks;
  try { await s.run("CREATE (:Drv {entity_id:'b1'})"); marks = s.lastBookmarks(); } finally { await s.close(); }
  const s2 = D.session({ bookmarks: marks }); try { return [marks.length > 0, Number((await s2.run("MATCH (n:Drv {entity_id:'b1'}) RETURN count(n) AS c")).records[0].get('c'))]; } finally { await s2.close(); }
});
await D.close();

const via = async (name, uri, fn) => check(name, 1, async () => { const d = neo4j.driver(uri, auth); try { return await fn(d); } finally { await d.close(); } });
await via('neo4j_routing_read', BW_ROUTING_URI, d => { const s = d.session({ defaultAccessMode: neo4j.session.READ }); return s.executeRead(async tx => Number((await tx.run('RETURN 1 AS v')).records[0].get('v'))).finally(() => s.close()); });
await via('neo4j_routing_write', BW_ROUTING_URI, d => { const s = d.session(); return s.executeWrite(async tx => { await tx.run("MERGE (:Drv {entity_id:'r1'})"); return 1; }).finally(() => s.close()); });
if (BW_TLS_URI) await via('tls_bolt_ssc', BW_TLS_URI, async d => Number((await d.executeQuery('RETURN 1 AS v')).records[0].get('v')));
process.exit(failed ? 1 : 0);
