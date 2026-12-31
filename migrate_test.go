package inbox

import (
	"context"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// The state of search_db before the package: the table came from a migration of the service.
const copied = `CREATE TABLE schema_migrations (version varchar PRIMARY KEY);
	CREATE TABLE processed_event (event_id uuid PRIMARY KEY, processed_at timestamptz NOT NULL DEFAULT now());
	INSERT INTO processed_event (event_id) SELECT uuidv7() FROM generate_series(1, 212)`

// The step of README.md for such a database.
const adopt = `CREATE TABLE IF NOT EXISTS inbox_migrations (version varchar PRIMARY KEY);
	INSERT INTO inbox_migrations VALUES ('20261224000001');
	REVOKE ALL ON inbox_migrations FROM PUBLIC, NAME_app`

func TestAConvertedDatabaseIsLikeANewOne(t *testing.T) {
	fresh := newDatabase(t, "fresh")
	fresh.migrate(t, true)
	fresh.migrate(t, true) // nothing left to do
	a := fresh.shape(t)
	if !strings.Contains(a, "processed_event svc_app INSERT") || strings.Contains(a, "inbox_migrations svc_app") {
		t.Errorf("rights of the app role:\n%s", a)
	}

	for name, forgotten := range map[string]bool{"converted": false, "late": true} {
		t.Run(name, func(t *testing.T) {
			converted := newDatabase(t, name)
			converted.exec(t, copied)
			if forgotten { // the step comes after a run of migrate.sh, which has made the list
				converted.migrate(t, false) // stops: the table is there already
			}
			converted.exec(t, strings.ReplaceAll(adopt, "NAME", name))
			converted.migrate(t, true)
			if n := converted.text(t, "SELECT count(*)::text FROM processed_event"); n != "212" {
				t.Errorf("%s rows after the step, want 212", n)
			}
			if b := converted.shape(t); a != b {
				t.Errorf("new:\n%s\n\nconverted:\n%s", a, b)
			}
		})
	}
}

// shape is the columns, keys and rights of both tables, without the name of the service.
func (d database) shape(t *testing.T) string {
	t.Helper()
	const shape = `SELECT replace(string_agg(line, E'\n' ORDER BY replace(line, 'NAME_', 'svc_')), 'NAME_', 'svc_') FROM (
		SELECT concat_ws(' ', c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, pg_get_expr(d.adbin, d.adrelid)) AS line
		FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 LEFT JOIN pg_attrdef d ON (d.adrelid, d.adnum) = (c.oid, a.attnum)
		WHERE c.relname IN ('processed_event', 'inbox_migrations')
		UNION ALL SELECT concat_ws(' ', conrelid::regclass, conname, pg_get_constraintdef(oid)) FROM pg_constraint
		WHERE conrelid IN ('processed_event'::regclass, 'inbox_migrations'::regclass)
		UNION ALL SELECT replace(indexdef, 'public.', '') FROM pg_indexes WHERE tablename = 'processed_event'
		UNION ALL SELECT concat_ws(' ', table_name, grantee, privilege_type) FROM information_schema.role_table_grants
		WHERE table_name IN ('processed_event', 'inbox_migrations')) x`
	return d.text(t, strings.ReplaceAll(shape, "NAME", d.name))
}

// The platform gives the app role rights on every new table. The package must not depend on that.
func TestTheAppRoleCanInsertWithoutDefaultRights(t *testing.T) {
	d := newDatabase(t, "strict")
	d.exec(t, "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE ALL ON TABLES FROM strict_app")
	d.migrate(t, true)
	if got := d.text(t, `SELECT (has_table_privilege('strict_app', 'processed_event', 'INSERT') AND has_table_privilege('strict_app',
		'processed_event', 'SELECT') AND has_function_privilege('strict_app', 'inbox_cleanup()', 'EXECUTE'))::text`); got != "true" {
		t.Error("strict_app cannot read and insert into processed_event, or not call inbox_cleanup")
	}
}

type database struct {
	name string // of the service: NAME_db, NAME_migrate, NAME_app
	conn *pgx.Conn
}

// newDatabase makes an empty one as the platform does (infra/compose/tools/provision.py). conn has the role NAME_migrate.
func newDatabase(t *testing.T, name string) database {
	t.Helper()
	root := connect(t, "postgres", "postgres")
	for _, sql := range []string{
		"DROP DATABASE IF EXISTS NAME_db WITH (FORCE)", "DROP ROLE IF EXISTS NAME_migrate, NAME_app",
		"CREATE ROLE NAME_migrate LOGIN PASSWORD 'SECRET'", "CREATE ROLE NAME_app LOGIN PASSWORD 'SECRET'",
		"CREATE DATABASE NAME_db OWNER NAME_migrate",
	} {
		sql = strings.NewReplacer("NAME", name, "SECRET", os.Getenv("TEST_PG_PASSWORD")).Replace(sql)
		if _, err := root.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	d := database{name, connect(t, name+"_migrate", name+"_db")}
	d.exec(t, "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO "+name+"_app")
	return d
}

func address(user, db string) string {
	return (&url.URL{Scheme: "postgres", User: url.UserPassword(user, os.Getenv("TEST_PG_PASSWORD")),
		Host: os.Getenv("TEST_PG_HOST") + ":5432", Path: db, RawQuery: "sslmode=disable"}).String()
}

func connect(t *testing.T, user, db string) *pgx.Conn {
	t.Helper()
	c, err := pgx.Connect(t.Context(), address(user, db))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func (d database) exec(t *testing.T, sql string) {
	t.Helper()
	if _, err := d.conn.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
}

func (d database) text(t *testing.T, sql string) (s string) {
	t.Helper()
	if err := d.conn.QueryRow(t.Context(), sql).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func (d database) migrate(t *testing.T, works bool) {
	t.Helper()
	cmd := exec.Command("sh", "migrate.sh")
	cmd.Env = append(os.Environ(), "DATABASE_URL="+address(d.name+"_migrate", d.name+"_db"))
	if out, err := cmd.CombinedOutput(); (err == nil) != works {
		t.Fatalf("migrate.sh: %v\n%s", err, out)
	}
}
