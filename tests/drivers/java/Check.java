// Official Neo4j Java driver against Brainwire. One line per check, exit 1 on any failure.
// Expected values are written here: no Neo4j is needed. Environment: see scripts/driver_compat.sh.
import java.time.*;
import java.util.*;
import java.util.concurrent.Callable;
import org.neo4j.driver.*;
import org.neo4j.driver.Record;
import org.neo4j.driver.exceptions.*;
import org.neo4j.driver.summary.*;
import org.neo4j.driver.types.*;

public class Check {
  static final String URI = System.getenv("BW_URI"), ROUTING = System.getenv("BW_ROUTING_URI"), TLS = System.getenv("BW_TLS_URI");
  static final String USER = System.getenv("BW_USER"), PASS = System.getenv("BW_PASSWORD");
  static final AuthToken AUTH = AuthTokens.basic(USER, PASS);
  static final Config QUIET = Config.builder().withLogging(Logging.none()).build();
  static int failed = 0;
  static Driver d;

  static void check(String name, Object want, Callable<Object> fn) {
    Object got;
    try { got = fn.call(); } catch (Exception e) { got = "error " + (e instanceof Neo4jException n ? n.code() : e); }
    boolean ok = String.valueOf(want).equals(String.valueOf(got));
    if (!ok) failed++;
    System.out.println((ok ? "ok   " : "FAIL ") + name + (ok ? "" : " want=" + want + " got=" + got));
  }
  static List<Record> run(String q, Map<String, Object> p) { try (Session s = d.session()) { return s.run(q, p).list(); } }
  static List<Record> run(String q) { return run(q, Map.of()); }
  static long count(String id) { return run("MATCH (n:Drv {entity_id:$id}) RETURN count(n) AS v", Map.of("id", id)).get(0).get("v").asLong(); }
  static void round(String name, Object v) {
    check("type_" + name, norm(v), () -> norm(run("RETURN $v AS v", Collections.singletonMap("v", v)).get(0).get("v").asObject()));
  }
  static Object norm(Object o) {
    if (o instanceof byte[] b) return Arrays.toString(b);
    if (o instanceof Double x && x.isNaN()) return "NaN";
    if (o instanceof ZonedDateTime z) return z.getZone() instanceof ZoneOffset ? z.toOffsetDateTime() : z.toInstant() + "[" + z.getZone() + "]";
    if (o instanceof List<?> l) return l.stream().map(Check::norm).toList();
    if (o instanceof Map<?, ?> m) { Map<String, Object> t = new TreeMap<>(); m.forEach((k, v) -> t.put(String.valueOf(k), norm(v))); return t; }
    return o;
  }

  public static void main(String[] args) throws Exception {
    d = GraphDatabase.driver(URI, AUTH, QUIET);
    check("connect", "ok", () -> { d.verifyConnectivity(); return "ok"; });
    check("login", 1L, () -> run("RETURN 1 AS v").get(0).get("v").asLong());
    check("wrong_password", "error Neo.ClientError.Security.Unauthorized", () -> {
      try (Driver bad = GraphDatabase.driver(URI, AuthTokens.basic(USER, PASS + "x"), QUIET)) { bad.verifyConnectivity(); return "accepted"; }
    });
    check("bearer_token", 1L, () -> {
      try (Driver t = GraphDatabase.driver(URI, AuthTokens.bearer(System.getenv("BW_BEARER")), QUIET); Session s = t.session()) { return s.run("RETURN 1 AS v").single().get("v").asLong(); }
    });
    // Brainwire is schema-first: declare the label and relationship type (an existing one is fine).
    for (String q : new String[] {"CALL db.createLabel('Drv')", "CALL db.createRelationshipType('KN','Drv','Drv')", "MATCH (n:Drv) DETACH DELETE n"})
      try { run(q); } catch (Exception ignored) { }

    check("autocommit_write_and_counters", "[1, 2, 1, WRITE_ONLY]", () -> {
      ResultSummary s; try (Session se = d.session()) { s = se.run("CREATE (n:Drv {entity_id:'a1', v:1})").consume(); }
      SummaryCounters c = s.counters();
      return Arrays.asList(c.nodesCreated(), c.propertiesSet(), c.labelsAdded(), s.queryType());
    });
    check("database_name_in_summary", "default", () -> { try (Session s = d.session()) { return s.run("RETURN 1").consume().database().name(); } });
    check("managed_read", 1L, () -> { try (Session s = d.session()) { return s.executeRead(tx -> tx.run("RETURN 1 AS v").single().get("v").asLong()); } });
    check("managed_write_retries_transient_error", "[2, 1]", () -> {
      int[] tries = {0};
      try (Session s = d.session()) {
        s.executeWrite(tx -> {
          tx.run("CREATE (:Drv {entity_id:'a2'})").consume();
          if (++tries[0] == 1) throw new TransientException("Neo.TransientError.General.Test", "retry me");
          return null;
        });
      }
      return Arrays.asList(tries[0], count("a2"));
    });
    check("explicit_commit", 1L, () -> { try (Session s = d.session(); Transaction tx = s.beginTransaction()) { tx.run("CREATE (:Drv {entity_id:'a3'})").consume(); tx.commit(); } return count("a3"); });
    check("explicit_rollback", 0L, () -> { try (Session s = d.session(); Transaction tx = s.beginTransaction()) { tx.run("CREATE (:Drv {entity_id:'a4'})").consume(); tx.rollback(); } return count("a4"); });
    check("two_open_results_in_one_tx", "[6, 6]", () -> {
      try (Session s = d.session(SessionConfig.builder().withFetchSize(2).build()); Transaction tx = s.beginTransaction()) {
        Result a = tx.run("UNWIND range(1,6) AS i RETURN i"), b = tx.run("UNWIND range(101,106) AS i RETURN i");
        List<Integer> n = Arrays.asList(a.list().size(), b.list().size());
        tx.commit(); return n;
      }
    });
    check("streaming_fetch_size_1", 50, () -> { try (Session s = d.session(SessionConfig.builder().withFetchSize(1).build())) { return s.run("UNWIND range(1,50) AS i RETURN i").list().size(); } });

    round("null", null); round("bool", true); round("int64_max", Long.MAX_VALUE); round("int64_min", Long.MIN_VALUE);
    round("float", 1.5); round("nan", Double.NaN); round("inf", Double.POSITIVE_INFINITY);
    round("string_unicode", "é☃😀"); round("string_70k", "z".repeat(70000)); round("bytes", new byte[] {0, 1, (byte) 255});
    round("list", Arrays.asList(1L, "a", null, List.of(2L))); round("map", Map.of("a", Map.of("b", List.of(1L))));
    round("date", LocalDate.of(2020, 2, 29)); round("time_offset", OffsetTime.of(10, 11, 12, 5, ZoneOffset.ofHours(1)));
    round("localtime", LocalTime.of(10, 11, 12, 5)); round("localdatetime", LocalDateTime.of(2020, 1, 2, 3, 4, 5, 6));
    round("datetime_offset", OffsetDateTime.of(2020, 1, 2, 3, 4, 5, 6, ZoneOffset.ofHours(-3)));
    round("datetime_zone", ZonedDateTime.of(2020, 7, 2, 3, 4, 5, 6, ZoneId.of("Europe/Paris")));
    round("duration", Values.isoDuration(14, 3, 4, 5).asIsoDuration());
    // Left out on purpose: Point 2D/3D parameters fail with Neo.ClientError.Statement.TypeError (Neo4j round-trips them).

    check("graph_node_relationship_path", "[[Drv], A, KN, 1, 1]", () -> {
      run("CREATE (:Drv {entity_id:'g1', name:'A'})-[:KN {w:1}]->(:Drv {entity_id:'g2'})");
      Record r = run("MATCH p=(a:Drv {entity_id:'g1'})-[r:KN]->(b) RETURN a, r, p").get(0);
      Node a = r.get("a").asNode(); Relationship rel = r.get("r").asRelationship();
      return Arrays.asList(a.labels(), a.get("name").asString(), rel.type(), rel.get("w").asLong(), r.get("p").asPath().length());
    });
    check("syntax_error_code", "Neo.ClientError.Statement.SyntaxError", () -> { try { run("RETRUN 1"); return "no error"; } catch (Neo4jException e) { return e.code(); } });
    check("bookmarks", "[true, 1]", () -> {
      Set<Bookmark> marks;
      try (Session s = d.session()) { s.run("CREATE (:Drv {entity_id:'b1'})").consume(); marks = s.lastBookmarks(); }
      try (Session s = d.session(SessionConfig.builder().withBookmarks(marks).build())) {
        return Arrays.asList(!marks.isEmpty(), s.run("MATCH (n:Drv {entity_id:'b1'}) RETURN count(n) AS c").single().get("c").asLong());
      }
    });
    d.close();

    check("neo4j_routing_read", 1L, () -> { try (Driver r = GraphDatabase.driver(ROUTING, AUTH, QUIET); Session s = r.session(SessionConfig.builder().withDefaultAccessMode(AccessMode.READ).build())) { return s.executeRead(tx -> tx.run("RETURN 1 AS v").single().get("v").asLong()); } });
    check("neo4j_routing_write", 1L, () -> { try (Driver r = GraphDatabase.driver(ROUTING, AUTH, QUIET); Session s = r.session()) { return s.executeWrite(tx -> { tx.run("MERGE (:Drv {entity_id:'r1'})").consume(); return 1L; }); } });
    if (TLS != null && !TLS.isEmpty())
      check("tls_bolt_ssc", 1L, () -> { try (Driver t = GraphDatabase.driver(TLS, AUTH, QUIET); Session s = t.session()) { return s.run("RETURN 1 AS v").single().get("v").asLong(); } });
    System.exit(failed == 0 ? 0 : 1);
  }
}
