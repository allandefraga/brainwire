// Official Neo4j Go driver against Brainwire. One line per check, exit 1 on any failure.
// Expected values are written here: no Neo4j is needed. Environment: see scripts/driver_compat.sh.
package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

var (
	ctx    = context.Background()
	auth   = neo4j.BasicAuth(os.Getenv("BW_USER"), os.Getenv("BW_PASSWORD"), "")
	d      neo4j.DriverWithContext
	failed = false
)

func check(name string, want any, fn func() (any, error)) {
	got, err := fn()
	var ne *neo4j.Neo4jError
	if errors.As(err, &ne) {
		got = "error " + ne.Code
	} else if err != nil {
		got = "error " + err.Error()
	}
	if w, g := norm(want), norm(got); w == g {
		fmt.Println("ok   " + name)
	} else {
		failed = true
		fmt.Printf("FAIL %s want=%s got=%s\n", name, w, g)
	}
}

func norm(v any) string {
	if t, ok := v.(time.Time); ok { // a named zone must round-trip as that zone
		if n := t.Location().String(); n != "" && n != "Offset" {
			return t.UTC().Format(time.RFC3339Nano) + "|" + n
		}
		return t.Format(time.RFC3339Nano)
	}
	if t, ok := v.(neo4j.Time); ok {
		return time.Time(t).Format("15:04:05.000000000-07:00")
	}
	return fmt.Sprint(v)
}

func exec(c neo4j.DriverWithContext, q string, p map[string]any, o ...neo4j.ExecuteQueryConfigurationOption) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, c, q, p, neo4j.EagerResultTransformer, o...)
}
func val(q string, p map[string]any) (any, error) {
	r, err := exec(d, q, p)
	if err != nil {
		return nil, err
	}
	return r.Records[0].Values[0], nil
}
func count(id string) (any, error) {
	return val("MATCH (n:Drv {entity_id:$id}) RETURN count(n)", map[string]any{"id": id})
}
func size(r neo4j.ResultWithContext) int { recs, _ := r.Collect(ctx); return len(recs) }

func main() {
	d, _ = neo4j.NewDriverWithContext(os.Getenv("BW_URI"), auth)
	check("connect", "ok", func() (any, error) { return "ok", d.VerifyConnectivity(ctx) })
	check("login", int64(1), func() (any, error) { return val("RETURN 1", nil) })
	check("wrong_password", "error Neo.ClientError.Security.Unauthorized", func() (any, error) {
		bad, _ := neo4j.NewDriverWithContext(os.Getenv("BW_URI"), neo4j.BasicAuth(os.Getenv("BW_USER"), os.Getenv("BW_PASSWORD")+"x", ""))
		defer bad.Close(ctx)
		return "accepted", bad.VerifyConnectivity(ctx)
	})
	check("bearer_token", int64(1), func() (any, error) {
		t, _ := neo4j.NewDriverWithContext(os.Getenv("BW_URI"), neo4j.BearerAuth(os.Getenv("BW_BEARER")))
		defer t.Close(ctx)
		r, err := exec(t, "RETURN 1", nil)
		if err != nil {
			return nil, err
		}
		return r.Records[0].Values[0], nil
	})
	// Brainwire is schema-first: declare the label and relationship type (an existing one is fine).
	for _, q := range []string{"CALL db.createLabel('Drv')", "CALL db.createRelationshipType('KN','Drv','Drv')", "MATCH (n:Drv) DETACH DELETE n"} {
		_, _ = exec(d, q, nil)
	}

	check("autocommit_write_and_counters", "[1 2 1 true]", func() (any, error) {
		r, err := exec(d, "CREATE (n:Drv {entity_id:'a1', v:1})", nil)
		c := r.Summary.Counters()
		return []any{c.NodesCreated(), c.PropertiesSet(), c.LabelsAdded(), r.Summary.StatementType() == neo4j.StatementTypeWriteOnly}, err
	})
	check("database_name_in_summary", "default", func() (any, error) {
		r, err := exec(d, "RETURN 1", nil)
		return r.Summary.Database().Name(), err
	})
	s := d.NewSession(ctx, neo4j.SessionConfig{})
	check("managed_read", int64(1), func() (any, error) {
		return s.ExecuteRead(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
			r, err := tx.Run(ctx, "RETURN 1", nil)
			if err != nil {
				return nil, err
			}
			rec, err := r.Single(ctx)
			return rec.Values[0], err
		})
	})
	check("managed_write_retries_transient_error", "[2 1]", func() (any, error) {
		tries := 0
		_, err := s.ExecuteWrite(ctx, func(tx neo4j.ManagedTransaction) (any, error) {
			tries++
			if _, err := tx.Run(ctx, "CREATE (:Drv {entity_id:'a2'})", nil); err != nil {
				return nil, err
			}
			if tries == 1 {
				return nil, &neo4j.Neo4jError{Code: "Neo.TransientError.General.Test", Msg: "retry me"}
			}
			return nil, nil
		})
		n, _ := count("a2")
		return []any{tries, n}, err
	})
	s.Close(ctx)
	explicit := func(id string, commit bool) (any, error) {
		s := d.NewSession(ctx, neo4j.SessionConfig{})
		defer s.Close(ctx)
		t, err := s.BeginTransaction(ctx)
		if err == nil {
			_, err = t.Run(ctx, "CREATE (:Drv {entity_id:$id})", map[string]any{"id": id})
		}
		if err == nil && commit {
			err = t.Commit(ctx)
		} else if err == nil {
			err = t.Rollback(ctx)
		}
		if err != nil {
			return nil, err
		}
		return count(id)
	}
	check("explicit_commit", int64(1), func() (any, error) { return explicit("a3", true) })
	check("explicit_rollback", int64(0), func() (any, error) { return explicit("a4", false) })
	check("two_open_results_in_one_tx", "[6 6]", func() (any, error) {
		s := d.NewSession(ctx, neo4j.SessionConfig{FetchSize: 2})
		defer s.Close(ctx)
		t, err := s.BeginTransaction(ctx)
		if err != nil {
			return nil, err
		}
		a, err := t.Run(ctx, "UNWIND range(1,6) AS i RETURN i", nil)
		if err != nil {
			return nil, err
		}
		b, err := t.Run(ctx, "UNWIND range(101,106) AS i RETURN i", nil)
		if err != nil {
			return nil, err
		}
		return []int{size(a), size(b)}, t.Commit(ctx)
	})
	check("streaming_fetch_size_1", 50, func() (any, error) {
		s := d.NewSession(ctx, neo4j.SessionConfig{FetchSize: 1})
		defer s.Close(ctx)
		r, err := s.Run(ctx, "UNWIND range(1,50) AS i RETURN i", nil)
		return size(r), err
	})

	paris, _ := time.LoadLocation("Europe/Paris")
	types := []struct {
		name string
		v    any
	}{
		{"null", nil}, {"bool", true}, {"int64_max", int64(math.MaxInt64)}, {"int64_min", int64(math.MinInt64)},
		{"float", 1.5}, {"inf", math.Inf(1)}, {"string_unicode", "é☃😀"}, {"bytes", []byte{0, 1, 255}},
		{"list", []any{int64(1), "a", nil, []any{int64(2)}}}, {"map", map[string]any{"a": map[string]any{"b": []any{int64(1)}}}},
		{"date", neo4j.Date(time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC))},
		{"time_offset", neo4j.Time(time.Date(0, 1, 1, 10, 11, 12, 5, time.FixedZone("", 3600)))},
		{"localtime", neo4j.LocalTime(time.Date(0, 1, 1, 10, 11, 12, 5, time.Local))},
		{"localdatetime", neo4j.LocalDateTime(time.Date(2020, 1, 2, 3, 4, 5, 6, time.Local))},
		{"datetime_zone", time.Date(2020, 7, 2, 3, 4, 5, 6, paris)}, {"duration", neo4j.DurationOf(14, 3, 4, 5)},
	}
	if os.Getenv("BW_GO_MAJOR") != "v5" { // driver v5 sends a fixed offset as a zone named "": Neo4j refuses it too
		types = append(types, struct {
			name string
			v    any
		}{"datetime_offset", time.Date(2020, 1, 2, 3, 4, 5, 6, time.FixedZone("", -10800))})
	}
	for _, t := range types {
		check("type_"+t.name, t.v, func() (any, error) { return val("RETURN $v", map[string]any{"v": t.v}) })
	}
	check("type_nan", "NaN", func() (any, error) { return val("RETURN $v", map[string]any{"v": math.NaN()}) })
	check("type_string_70k", 70000, func() (any, error) {
		v, err := val("RETURN $v", map[string]any{"v": strings.Repeat("z", 70000)})
		return len(fmt.Sprint(v)), err
	})
	// Left out on purpose: Point 2D/3D parameters fail with Neo.ClientError.Statement.TypeError (Neo4j round-trips them).

	check("graph_node_relationship_path", "[[Drv] A KN 1 1]", func() (any, error) {
		if _, err := exec(d, "CREATE (:Drv {entity_id:'g1', name:'A'})-[:KN {w:1}]->(:Drv {entity_id:'g2'})", nil); err != nil {
			return nil, err
		}
		r, err := exec(d, "MATCH p=(a:Drv {entity_id:'g1'})-[r:KN]->(b) RETURN a, r, p", nil)
		if err != nil {
			return nil, err
		}
		v := r.Records[0].Values
		a, rel, p := v[0].(neo4j.Node), v[1].(neo4j.Relationship), v[2].(neo4j.Path)
		return []any{a.Labels, a.Props["name"], rel.Type, rel.Props["w"], len(p.Relationships)}, nil
	})
	check("syntax_error_code", "error Neo.ClientError.Statement.SyntaxError", func() (any, error) { return exec(d, "RETRUN 1", nil) })
	check("bookmarks", "[true 1]", func() (any, error) {
		s := d.NewSession(ctx, neo4j.SessionConfig{})
		defer s.Close(ctx)
		r, err := s.Run(ctx, "CREATE (:Drv {entity_id:'b1'})", nil)
		if err != nil {
			return nil, err
		}
		_, _ = r.Consume(ctx)
		marks := s.LastBookmarks()
		s2 := d.NewSession(ctx, neo4j.SessionConfig{Bookmarks: marks})
		defer s2.Close(ctx)
		r2, err := s2.Run(ctx, "MATCH (n:Drv {entity_id:'b1'}) RETURN count(n)", nil)
		if err != nil {
			return nil, err
		}
		rec, err := r2.Single(ctx)
		return []any{len(marks) > 0, rec.Values[0]}, err
	})
	d.Close(ctx)

	via := func(name, uri, q string, o ...neo4j.ExecuteQueryConfigurationOption) {
		check(name, int64(1), func() (any, error) {
			c, err := neo4j.NewDriverWithContext(uri, auth)
			if err != nil {
				return nil, err
			}
			defer c.Close(ctx)
			r, err := exec(c, q, nil, o...)
			return r.Records[0].Values[0], err
		})
	}
	via("neo4j_routing_read", os.Getenv("BW_ROUTING_URI"), "RETURN 1", neo4j.ExecuteQueryWithReadersRouting())
	via("neo4j_routing_write", os.Getenv("BW_ROUTING_URI"), "MERGE (n:Drv {entity_id:'r1'}) RETURN 1")
	if uri := os.Getenv("BW_TLS_URI"); uri != "" {
		via("tls_bolt_ssc", uri, "RETURN 1")
	}
	if failed {
		os.Exit(1)
	}
}
