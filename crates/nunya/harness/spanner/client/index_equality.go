package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// Benign native unique-index equality acceptance. Print counts/verdicts only.
func indexEqualityScenario(ctx context.Context, source bool) error {
	calls := &rpcCounter{calls: make(map[string]int)}
	if source {
		token, err := readToken(ctx, calls)
		if err != nil {
			return err
		}
		return os.WriteFile(os.Getenv("NUNYA_D2_FOREIGN_TOKEN"), []byte(token), 0600)
	}
	client, err := newClient(ctx, calls)
	if err != nil {
		return err
	}
	defer client.Close()
	columns := []string{"Email", "Phone"}
	tx := client.Single()
	row, err := tx.ReadRow(ctx, "Customers", spanner.Key{int64(4)}, columns)
	tx.Close()
	if err != nil {
		return err
	}
	var token, phone string
	if err := row.Columns(&token, &phone); err != nil {
		return err
	}
	if token == "" || strings.Contains(token, "@example.test") || phone != "[hidden]" {
		return errors.New("output mismatch")
	}
	check := func(row *spanner.Row) error {
		var got, masked string
		if err := row.Columns(&got, &masked); err != nil {
			return err
		}
		if got != token || masked != "[hidden]" {
			return errors.New("token/mask mismatch")
		}
		return nil
	}
	for _, index := range []string{"CustomersByEmailUnique", "CustomersByEmailFiltered", "CustomersByCountryEmail"} {
		key := spanner.Key{token}
		if index == "CustomersByCountryEmail" {
			key = spanner.Key{"CA", token}
		}
		tx := client.Single()
		row, err := tx.ReadRowUsingIndex(ctx, "Customers", index, key, columns)
		tx.Close()
		if err != nil {
			return err
		}
		if err := check(row); err != nil {
			return err
		}
		fmt.Printf("PASS index-equality SDK ReadRowUsingIndex %s arity=%d rows=1 same-token-mask\n", index, len(key))
	}
	tx = client.Single()
	rows := tx.ReadUsingIndex(ctx, "Customers", "CustomersByEmailUnique", spanner.Key{token}, columns)
	row, err = rows.Next()
	if err == nil {
		err = check(row)
	}
	if err == nil {
		if _, next := rows.Next(); next != iterator.Done {
			err = errors.New("expected at most one row")
		}
	}
	rows.Stop()
	tx.Close()
	if err != nil {
		return err
	}
	fmt.Println("PASS index-equality SDK ReadUsingIndex rows=1 end-of-stream")
	tx = client.Single()
	rows = tx.ReadUsingIndex(ctx, "Customers", "CustomersByCountryEmail", spanner.Key{"ZZ", token}, columns)
	_, err = rows.Next()
	rows.Stop()
	tx.Close()
	if err != iterator.Done {
		return errors.New("expected empty exact lookup")
	}
	fmt.Println("PASS index-equality SDK ReadUsingIndex unmatched composite rows=0")
	foreign, err := os.ReadFile(os.Getenv("NUNYA_D2_FOREIGN_TOKEN"))
	if err != nil {
		return err
	}
	denied := 0
	for _, test := range []struct {
		name, index string
		keys        spanner.KeySet
		code        string
	}{
		{"nonunique", "CustomersByEmail", spanner.Key{token}, "NY004"},
		{"implicit-pk-suffix", "CustomersByEmailUnique", spanner.Key{token, int64(4)}, "NY004"},
		{"prefix", "CustomersByCountryEmail", spanner.Key{"CA"}, "NY004"},
		{"multiple", "CustomersByEmailUnique", spanner.KeySets(spanner.Key{token}, spanner.Key{token}), "NY004"},
		{"all", "CustomersByEmailUnique", spanner.AllKeys(), "NY004"},
		{"range", "CustomersByEmailUnique", spanner.KeyRange{Start: spanner.Key{token}, End: spanner.Key{token}, Kind: spanner.ClosedClosed}, "NY004"},
		{"nullable-null", "CustomersByEmailUnique", spanner.Key{spanner.NullString{}}, "NY004"},
		{"filtered-null", "CustomersByEmailFiltered", spanner.Key{spanner.NullString{}}, "NY004"},
		{"composite-null", "CustomersByCountryEmail", spanner.Key{spanner.NullString{}, token}, "NY004"},
		{"foreign-context", "CustomersByEmailUnique", spanner.Key{string(foreign)}, "NY003"},
		{"plaintext", "CustomersByEmailUnique", spanner.Key{"dave@example.test"}, "NY003"},
	} {
		tx := client.Single()
		rows := tx.ReadUsingIndex(ctx, "Customers", test.index, test.keys, columns)
		_, err := rows.Next()
		rows.Stop()
		tx.Close()
		if err == nil || !strings.Contains(err.Error(), test.code) {
			return fmt.Errorf("expected refusal %s status=%s", test.name, status.Code(err))
		}
		denied++
		fmt.Printf("PASS index-equality SDK refused %s %s rows=0\n", test.name, test.code)
	}
	conn, err := grpc.NewClient(os.Getenv("NUNYA_D2_NATIVE"), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithChainUnaryInterceptor(calls.unary(os.Getenv("NUNYA_D2_BEARER"))))
	if err != nil {
		return err
	}
	defer conn.Close()
	raw := sppb.NewSpannerClient(conn)
	session, err := raw.CreateSession(ctx, &sppb.CreateSessionRequest{Database: os.Getenv("NUNYA_D2_DATABASE")})
	if err != nil {
		return err
	}
	defer func() { _, _ = raw.DeleteSession(ctx, &sppb.DeleteSessionRequest{Name: session.GetName()}) }()
	key, _ := structpb.NewList([]any{token})
	result, err := raw.Read(ctx, &sppb.ReadRequest{Session: session.GetName(), Table: "Customers", Index: "CustomersByEmailUnique", Columns: columns, KeySet: &sppb.KeySet{Keys: []*structpb.ListValue{key}}})
	if err != nil {
		return err
	}
	if len(result.GetRows()) != 1 || len(result.GetRows()[0].GetValues()) != 2 || result.GetRows()[0].GetValues()[0].GetStringValue() != token || result.GetRows()[0].GetValues()[1].GetStringValue() != "[hidden]" {
		return errors.New("unary output mismatch")
	}
	fmt.Printf("PASS index-equality unary Read rows=1 same-token-mask refusals=%d\n", denied)
	return nil
}
