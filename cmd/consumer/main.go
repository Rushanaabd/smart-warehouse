package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gocql/gocql"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	ProductID  string `json:"product_id"`
	OrderID    string `json:"order_id,omitempty"`
	Quantity   int    `json:"quantity"`
	ZoneID     string `json:"zone_id"`
	FromZone   string `json:"from_zone,omitempty"`
	ToZone     string `json:"to_zone,omitempty"`
	SupplierID string `json:"supplier_id,omitempty"`
	Timestamp  int64  `json:"timestamp"`
}

type stock struct {
	avail, resv int
	supplier    string
}

var (
	db      *gocql.Session
	reader  *kafka.Reader
	dlq     *kafka.Writer
	brokers []string

	stateMu sync.Mutex
	lastTs  = map[string]int64{}

	statsMu  sync.Mutex
	byType   = map[string]int64{}
	durSum   float64
	durCount int64
	writeErr atomic.Int64
)

func main() {
	brokers = split(env("KAFKA_BROKERS", "kafka:9092"))
	hosts := split(env("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3"))

	var err error
	for i := 1; ; i++ {
		if db, err = connect(hosts); err == nil {
			break
		}
		log.Printf("cassandra: %v", err)
		if i > 30 {
			log.Fatal(err)
		}
		time.Sleep(3 * time.Second)
	}
	defer db.Close()
	schema()

	dlq = &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        env("KAFKA_DLQ_TOPIC", "warehouse-events-dlq"),
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.LeastBytes{},
	}
	defer dlq.Close()

	reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        env("KAFKA_GROUP_ID", "warehouse-state-consumer"),
		Topic:          env("KAFKA_TOPIC", "warehouse-events"),
		CommitInterval: 0,
	})
	defer reader.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		http.HandleFunc("/metrics", metrics)
		http.HandleFunc("/health", health)
		_ = http.ListenAndServe(":8080", nil)
	}()

	log.Print("consumer started")
	for {
		m, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("fetch: %v", err)
			continue
		}
		process(ctx, m)
	}
}

func process(ctx context.Context, m kafka.Message) {
	var e Event
	if err := json.Unmarshal(m.Value, &e); err != nil {
		reason := "invalid JSON: " + err.Error()
		log.Printf("dlq event_id=%q event_type=%q partition=%d offset=%d reason=%q", "", "", m.Partition, m.Offset, reason)
		toDLQ(Event{}, m.Value, reason)
		_ = reader.CommitMessages(ctx, m)
		return
	}
	if err := validate(e); err != nil {
		log.Printf("dlq event_id=%s event_type=%s partition=%d offset=%d reason=%q", e.EventID, e.EventType, m.Partition, m.Offset, err.Error())
		toDLQ(e, m.Value, err.Error())
		_ = reader.CommitMessages(ctx, m)
		return
	}
	if isLate(e) {
		log.Printf("skip late event_id=%s event_type=%s partition=%d offset=%d", e.EventID, e.EventType, m.Partition, m.Offset)
		_ = reader.CommitMessages(ctx, m)
		return
	}

	claimed, err := claimEvent(ctx, e, m)
	if err != nil {
		writeErr.Add(1)
		reason := "claim event: " + err.Error()
		log.Printf("dlq event_id=%s event_type=%s partition=%d offset=%d reason=%q", e.EventID, e.EventType, m.Partition, m.Offset, reason)
		toDLQ(e, m.Value, reason)
		_ = reader.CommitMessages(ctx, m)
		return
	}
	if !claimed {
		log.Printf("skip duplicate event_id=%s event_type=%s partition=%d offset=%d", e.EventID, e.EventType, m.Partition, m.Offset)
		_ = reader.CommitMessages(ctx, m)
		return
	}

	start := time.Now()
	if err := handle(ctx, e); err != nil {
		writeErr.Add(1)
		_ = unclaimEvent(ctx, e.EventID)
		log.Printf("dlq event_id=%s event_type=%s partition=%d offset=%d reason=%q", e.EventID, e.EventType, m.Partition, m.Offset, err.Error())
		toDLQ(e, m.Value, err.Error())
		_ = reader.CommitMessages(ctx, m)
		return
	}
	markTimestamp(e)
	record(e.EventType, time.Since(start))
	log.Printf("processed event_id=%s event_type=%s partition=%d offset=%d", e.EventID, e.EventType, m.Partition, m.Offset)
	if err := reader.CommitMessages(ctx, m); err != nil {
		log.Printf("commit failed event_id=%s partition=%d offset=%d: %v", e.EventID, m.Partition, m.Offset, err)
	}
}

func handle(ctx context.Context, e Event) error {
	q := e.Quantity
	switch e.EventType {
	case "PRODUCT_RECEIVED":
		return apply(ctx, e, e.SupplierID, true, change{e.ZoneID, q, 0})
	case "PRODUCT_SHIPPED":
		return apply(ctx, e, "", true, change{e.ZoneID, -q, 0})
	case "PRODUCT_RESERVED", "ORDER_CREATED":
		return apply(ctx, e, "", true, change{e.ZoneID, -q, q})
	case "PRODUCT_RELEASED":
		return apply(ctx, e, "", true, change{e.ZoneID, q, -q})
	case "ORDER_COMPLETED":
		return apply(ctx, e, "", true, change{e.ZoneID, 0, -q})
	case "PRODUCT_MOVED":
		return apply(ctx, e, "", false,
			change{e.FromZone, -q, 0}, change{e.ToZone, q, 0})
	case "INVENTORY_COUNTED":
		cur, err := readStock(ctx, "inventory_by_product_zone", "product_id=? AND zone_id=?", e.ProductID, e.ZoneID)
		if err != nil {
			return err
		}
		return apply(ctx, e, "", true, change{e.ZoneID, q - cur.avail, 0})
	default:
		return fmt.Errorf("unknown event_type: %s", e.EventType)
	}
}

type change struct {
	zone          string
	dAvail, dResv int
}

func apply(ctx context.Context, e Event, supplier string, total bool, changes ...change) error {
	b := db.NewBatch(gocql.LoggedBatch).WithContext(ctx)
	var dA, dR int

	for _, c := range changes {
		pz, err := readStock(ctx, "inventory_by_product_zone", "product_id=? AND zone_id=?", e.ProductID, c.zone)
		if err != nil {
			return err
		}
		b.Query(`INSERT INTO warehouse.inventory_by_product_zone (product_id, zone_id, available_quantity, reserved_quantity, supplier_id) VALUES (?,?,?,?,?)`,
			e.ProductID, c.zone, pz.avail+c.dAvail, pz.resv+c.dResv, pick(supplier, pz.supplier))

		z, err := readStock(ctx, "inventory_by_zone", "zone_id=? AND product_id=?", c.zone, e.ProductID)
		if err != nil {
			return err
		}
		b.Query(`INSERT INTO warehouse.inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity, supplier_id) VALUES (?,?,?,?,?)`,
			c.zone, e.ProductID, z.avail+c.dAvail, z.resv+c.dResv, pick(supplier, z.supplier))

		dA += c.dAvail
		dR += c.dResv
	}

	if total {
		p, err := readStock(ctx, "inventory_by_product", "product_id=?", e.ProductID)
		if err != nil {
			return err
		}
		b.Query(`INSERT INTO warehouse.inventory_by_product (product_id, available_quantity, reserved_quantity, supplier_id) VALUES (?,?,?,?)`,
			e.ProductID, p.avail+dA, p.resv+dR, pick(supplier, p.supplier))
	}

	switch e.EventType {
	case "ORDER_CREATED":
		now := time.Now().UTC()
		b.Query(`INSERT INTO warehouse.orders (order_id, product_id, zone_id, quantity, status, created_at, updated_at, last_event_id) VALUES (?,?,?,?,?,?,?,?)`,
			e.OrderID, e.ProductID, e.ZoneID, e.Quantity, "CREATED", now, now, e.EventID)
	case "ORDER_COMPLETED":
		now := time.Now().UTC()
		b.Query(`UPDATE warehouse.orders SET product_id=?, zone_id=?, quantity=?, status=?, updated_at=?, last_event_id=? WHERE order_id=?`,
			e.ProductID, e.ZoneID, e.Quantity, "COMPLETED", now, e.EventID, e.OrderID)
	}

	return db.ExecuteBatch(b)
}

func readStock(ctx context.Context, table, where string, args ...any) (stock, error) {
	var s stock
	q := fmt.Sprintf("SELECT available_quantity, reserved_quantity, supplier_id FROM warehouse.%s WHERE %s", table, where)
	err := db.Query(q, args...).WithContext(ctx).Scan(&s.avail, &s.resv, &s.supplier)
	if err == gocql.ErrNotFound {
		return stock{}, nil
	}
	return s, err
}

func connect(hosts []string) (*gocql.Session, error) {
	c := gocql.NewCluster(hosts...)
	c.Consistency = gocql.Quorum
	c.Timeout = 10 * time.Second
	return c.CreateSession()
}

func schema() {
	stmts := []string{
		`CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class':'NetworkTopologyStrategy','datacenter1':'3'}`,
		`CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (product_id text, zone_id text, available_quantity int, reserved_quantity int, supplier_id text, PRIMARY KEY (product_id, zone_id))`,
		`CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (product_id text PRIMARY KEY, available_quantity int, reserved_quantity int, supplier_id text)`,
		`CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (zone_id text, product_id text, available_quantity int, reserved_quantity int, supplier_id text, PRIMARY KEY (zone_id, product_id))`,
		`CREATE TABLE IF NOT EXISTS warehouse.orders (order_id text PRIMARY KEY, product_id text, zone_id text, quantity int, status text, created_at timestamp, updated_at timestamp, last_event_id text)`,
		`CREATE TABLE IF NOT EXISTS warehouse.processed_events (event_id text PRIMARY KEY, event_type text, product_id text, kafka_partition int, kafka_offset bigint, processed_at timestamp)`,
	}
	for _, q := range stmts {
		if err := execRetry(q); err != nil {
			log.Fatal(err)
		}
	}
}

func execRetry(q string) error {
	var err error
	for i := 0; i < 10; i++ {
		if err = db.Query(q).Exec(); err == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return err
}

func metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")

	statsMu.Lock()
	by := make(map[string]int64, len(byType))
	for k, v := range byType {
		by[k] = v
	}
	sum, count := durSum, durCount
	statsMu.Unlock()

	fmt.Fprintln(w, "# TYPE events_processed_total counter")
	for t, n := range by {
		fmt.Fprintf(w, "events_processed_total{event_type=%q} %d\n", t, n)
	}
	fmt.Fprintln(w, "# TYPE event_processing_duration_seconds summary")
	fmt.Fprintf(w, "event_processing_duration_seconds_sum %f\n", sum)
	fmt.Fprintf(w, "event_processing_duration_seconds_count %d\n", count)
	fmt.Fprintln(w, "# TYPE consumer_lag gauge")
	fmt.Fprintf(w, "consumer_lag %d\n", reader.Stats().Lag)
	fmt.Fprintln(w, "# TYPE cassandra_write_errors_total counter")
	fmt.Fprintf(w, "cassandra_write_errors_total %d\n", writeErr.Load())
}

func health(w http.ResponseWriter, _ *http.Request) {
	var name string
	if err := db.Query("SELECT cluster_name FROM system.local").Scan(&name); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintln(w, err)
		return
	}
	fmt.Fprintln(w, "ok")
}

func record(t string, d time.Duration) {
	statsMu.Lock()
	byType[t]++
	durSum += d.Seconds()
	durCount++
	statsMu.Unlock()
}

func claimEvent(ctx context.Context, e Event, m kafka.Message) (bool, error) {
	prev := make(map[string]interface{})
	return db.Query(
		`INSERT INTO warehouse.processed_events (event_id, event_type, product_id, kafka_partition, kafka_offset, processed_at) VALUES (?,?,?,?,?,?) IF NOT EXISTS`,
		e.EventID, e.EventType, e.ProductID, m.Partition, m.Offset, time.Now().UTC(),
	).WithContext(ctx).MapScanCAS(prev)
}

func unclaimEvent(ctx context.Context, eventID string) error {
	return db.Query(`DELETE FROM warehouse.processed_events WHERE event_id=?`, eventID).WithContext(ctx).Exec()
}

func isLate(e Event) bool {
	stateMu.Lock()
	defer stateMu.Unlock()
	last, ok := lastTs[e.ProductID]
	return ok && e.Timestamp > 0 && e.Timestamp < last
}

func markTimestamp(e Event) {
	stateMu.Lock()
	if e.Timestamp > lastTs[e.ProductID] {
		lastTs[e.ProductID] = e.Timestamp
	}
	stateMu.Unlock()
}

func validate(e Event) error {
	if e.EventID == "" || e.ProductID == "" {
		return fmt.Errorf("event_id and product_id are required")
	}
	if e.Quantity < 0 {
		return fmt.Errorf("quantity must be >= 0")
	}
	switch e.EventType {
	case "PRODUCT_MOVED":
		if e.FromZone == "" || e.ToZone == "" {
			return fmt.Errorf("from_zone and to_zone are required")
		}
	case "ORDER_CREATED", "ORDER_COMPLETED":
		if e.ZoneID == "" {
			return fmt.Errorf("zone_id is required")
		}
		if e.OrderID == "" {
			return fmt.Errorf("order_id is required for %s", e.EventType)
		}
	case "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED", "INVENTORY_COUNTED":
		if e.ZoneID == "" {
			return fmt.Errorf("zone_id is required")
		}
	default:
		return fmt.Errorf("unknown event_type: %s", e.EventType)
	}
	return nil
}

func toDLQ(e Event, raw []byte, reason string) {
	payload := map[string]any{"original_event": e, "error_reason": reason, "failed_at": time.Now().UTC()}
	if e.EventID == "" {
		payload["raw_value"] = string(raw)
	}
	b, _ := json.Marshal(payload)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := dlq.WriteMessages(ctx, kafka.Message{Value: b}); err != nil {
		log.Printf("dlq: %v", err)
	}
}

func pick(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
