package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(os.Args[1])
	check(err)
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(err)
	defer pool.Close()
	var pid uint32
	for i, expected := range []string{"one", "two"} {
		check(pool.AcquireFunc(ctx, func(c *pgxpool.Conn) error {
			if i == 0 {
				pid = c.Conn().PgConn().PID()
			}
			if pid != c.Conn().PgConn().PID() {
				return fmt.Errorf("connection was replaced")
			}
			stmt, err := c.Conn().Prepare(ctx, "find", "SELECT name, value FROM sample WHERE id=$1")
			if err != nil {
				return err
			}
			if !slices.Equal(stmt.ParamOIDs, []uint32{pgtype.Int4OID}) || len(stmt.Fields) != 2 ||
				stmt.Fields[0].DataTypeOID != pgtype.TextOID || stmt.Fields[1].DataTypeOID != pgtype.Float8OID {
				return fmt.Errorf("wrong statement metadata: %+v", stmt)
			}
			var name string
			var value *float64
			if err := c.QueryRow(ctx, "find", i+1).Scan(&name, &value); err != nil {
				return err
			}
			if name != expected || (i == 0 && (value == nil || *value != 1.25)) || (i == 1 && value != nil) {
				return fmt.Errorf("wrong row for %d", i+1)
			}
			return nil
		}))
	}
	var price pgtype.Numeric
	check(price.Scan("-123.456"))
	ts := time.Date(2025, 1, 2, 3, 4, 5, 123456000, time.UTC)
	var id pgtype.UUID
	check(id.Scan("12345678-1234-5678-9012-345678901234"))
	var gotPrice pgtype.Numeric
	var gotTS time.Time
	var gotID pgtype.UUID
	var doc map[string]bool
	var ids []int32
	check(pool.QueryRow(ctx,
		`SELECT $1::numeric(12,3), $2::timestamp, $3::uuid, $4::json, $5::int4[]`,
		price, ts, id, map[string]bool{"ok": true}, []int32{-7, 42},
	).Scan(&gotPrice, &gotTS, &gotID, &doc, &ids))
	if !gotPrice.Valid || gotPrice.Int.Cmp(price.Int) != 0 || gotPrice.Exp != price.Exp ||
		!gotTS.Equal(ts) || gotID != id || !doc["ok"] || !slices.Equal(ids, []int32{-7, 42}) {
		panic("wrong typed parameter round trip")
	}
}
