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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// indexScenario uses the public SDK helpers plus a unary Read on the same route.
// Print only verdicts and counts, never credentials, values or returned tokens.
func indexScenario(ctx context.Context) error {
	calls := &rpcCounter{calls: make(map[string]int)}
	client, err := newClient(ctx, calls)
	if err != nil {
		return err
	}
	defer client.Close()
	columns := []string{"Email", "Phone"}
	checkRow := func(row *spanner.Row) error {
		var email, phone string
		if err := row.Columns(&email, &phone); err != nil {
			return err
		}
		if email == "" || strings.Contains(email, "@example.test") || phone != "[hidden]" {
			return errors.New("output policy mismatch")
		}
		return nil
	}
	for _, test := range []struct {
		name  string
		keys  spanner.KeySet
		count int
	}{
		{"prefix", spanner.Key{"US"}, 2},
		{"all", spanner.AllKeys(), 5},
		{"range", spanner.KeyRange{Start: spanner.Key{"GB"}, End: spanner.Key{"US"}, Kind: spanner.ClosedOpen}, 2},
	} {
		tx := client.Single()
		rows := tx.ReadUsingIndex(ctx, "Customers", "CustomersByCountry", test.keys, columns)
		count := 0
		for {
			row, err := rows.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				rows.Stop()
				tx.Close()
				return err
			}
			if err := checkRow(row); err != nil {
				rows.Stop()
				tx.Close()
				return err
			}
			count++
		}
		rows.Stop()
		tx.Close()
		if count != test.count {
			return errors.New("index row count mismatch")
		}
		fmt.Printf("PASS index SDK ReadUsingIndex %s rows=%d token-mask\n", test.name, count)
	}
	tx := client.Single()
	row, err := tx.ReadRowUsingIndex(ctx, "Customers", "CustomersByCountry", spanner.Key{"CA"}, columns)
	tx.Close()
	if err != nil {
		return err
	}
	if err := checkRow(row); err != nil {
		return err
	}
	fmt.Println("PASS index SDK ReadRowUsingIndex unique-declared-key rows=1 token-mask")
	// A protected index remains unavailable even with a token equality key.
	var token, masked string
	if err := row.Columns(&token, &masked); err != nil {
		return err
	}
	for _, test := range []struct {
		name, index string
		key         spanner.Key
	}{
		{"unknown", "MissingIndex", spanner.Key{"US"}},
		{"protected-equality", "CustomersByEmail", spanner.Key{token}},
	} {
		tx := client.Single()
		_, err := tx.ReadRowUsingIndex(ctx, "Customers", test.index, test.key, columns)
		tx.Close()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "NY004") {
			return errors.New("expected index refusal")
		}
		fmt.Printf("PASS index SDK %s NY004\n", test.name)
	}
	conn, err := grpc.NewClient(os.Getenv("NUNYA_D2_NATIVE"), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(calls.unary(os.Getenv("NUNYA_D2_BEARER"))))
	if err != nil {
		return err
	}
	defer conn.Close()
	raw := sppb.NewSpannerClient(conn)
	// Interceptor supplies the same bearer as the high-level SDK.
	session, err := raw.CreateSession(ctx, &sppb.CreateSessionRequest{Database: os.Getenv("NUNYA_D2_DATABASE")})
	if err != nil {
		return err
	}
	defer func() { _, _ = raw.DeleteSession(ctx, &sppb.DeleteSessionRequest{Name: session.GetName()}) }()
	key, _ := structpb.NewList([]any{"CA"})
	result, err := raw.Read(ctx, &sppb.ReadRequest{Session: session.GetName(), Table: "Customers", Index: "CustomersByCountry",
		Columns: columns, KeySet: &sppb.KeySet{Keys: []*structpb.ListValue{key}}})
	if err != nil {
		return err
	}
	if len(result.GetRows()) != 1 {
		return errors.New("unary index row count mismatch")
	}
	values := result.GetRows()[0].GetValues()
	if len(values) != 2 || values[0].GetStringValue() != token || values[1].GetStringValue() != "[hidden]" {
		return errors.New("unary output policy mismatch")
	}
	fmt.Println("PASS index unary Read rows=1 same-token-mask")
	calls.mu.Lock()
	stream, unary := calls.calls["/google.spanner.v1.Spanner/StreamingRead"], calls.calls["/google.spanner.v1.Spanner/Read"]
	calls.mu.Unlock()
	if stream < 6 || unary != 1 {
		return errors.New("missing read RPC attempts")
	}
	fmt.Printf("PASS index RPC-attempts StreamingRead=%d Read=%d allowed-streams=4 allowed-unary=1\n", stream, unary)
	return nil
}
