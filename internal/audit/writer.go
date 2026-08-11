package audit

import (
	"context"
	"database/sql"
	"log"
	"sync"
	"time"

	"github.com/api-gateway/internal/metrics"
	"github.com/lib/pq"
)

type AuditRecord struct {
	TraceID         string
	OrgID           string
	Endpoint        string
	Decision        string
	BackendServedBy string
	StatusCode      int
	LatencyMs       int
	CostUSD         float64
}

type CBEvent struct {
	BackendURL string
	FromState  string
	ToState    string
	Reason     string
}

type Writer struct {
	db       *sql.DB
	ch       chan AuditRecord
	cbCh     chan CBEvent
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

func NewWriter(db *sql.DB) *Writer {
	ctx, cancel := context.WithCancel(context.Background())
	w := &Writer{
		db:     db,
		ch:     make(chan AuditRecord, 1000),
		cbCh:   make(chan CBEvent, 1000),
		ctx:    ctx,
		cancel: cancel,
	}
	w.wg.Add(1)
	go w.startLoop()
	return w
}

func (w *Writer) RecordCBEvent(ev CBEvent) {
	select {
	case w.cbCh <- ev:
	default:
		// Drop silently if full
	}
}

func (w *Writer) Record(rec AuditRecord) {
	select {
	case w.ch <- rec:
	default:
		metrics.AuditWritesDroppedTotal.Inc()
	}
}

func (w *Writer) Close() {
	w.cancel()
	w.wg.Wait()
}

func (w *Writer) startLoop() {
	defer w.wg.Done()
	
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	maxBatchSize := 100
	batch := make([]AuditRecord, 0, maxBatchSize)
	cbBatch := make([]CBEvent, 0, maxBatchSize)

	flush := func() {
		if len(batch) > 0 {
			if err := w.flushBatch(batch); err != nil {
				log.Printf("Failed to flush audit batch: %v", err)
			}
			batch = make([]AuditRecord, 0, maxBatchSize)
		}
		if len(cbBatch) > 0 {
			if err := w.flushCBBatch(cbBatch); err != nil {
				log.Printf("Failed to flush cb events: %v", err)
			}
			cbBatch = make([]CBEvent, 0, maxBatchSize)
		}
	}

	for {
		select {
		case <-w.ctx.Done():
			close(w.ch)
			for rec := range w.ch {
				batch = append(batch, rec)
			}
			close(w.cbCh)
			for ev := range w.cbCh {
				cbBatch = append(cbBatch, ev)
			}
			flush()
			return
		case <-ticker.C:
			flush()
		case rec := <-w.ch:
			batch = append(batch, rec)
			if len(batch) >= maxBatchSize {
				flush()
			}
		case ev := <-w.cbCh:
			cbBatch = append(cbBatch, ev)
			if len(cbBatch) >= maxBatchSize {
				flush()
			}
		}
	}
}

func (w *Writer) flushCBBatch(batch []CBEvent) error {
	txn, err := w.db.Begin()
	if err != nil {
		return err
	}
	
	stmt, err := txn.Prepare(pq.CopyIn("circuit_breaker_events", "backend_url", "from_state", "to_state", "reason"))
	if err != nil {
		txn.Rollback()
		return err
	}
	
	for _, rec := range batch {
		_, err = stmt.Exec(rec.BackendURL, rec.FromState, rec.ToState, rec.Reason)
		if err != nil {
			stmt.Close()
			txn.Rollback()
			return err
		}
	}
	
	_, err = stmt.Exec()
	if err != nil {
		stmt.Close()
		txn.Rollback()
		return err
	}
	
	err = stmt.Close()
	if err != nil {
		txn.Rollback()
		return err
	}
	
	return txn.Commit()
}

func (w *Writer) flushBatch(batch []AuditRecord) error {
	txn, err := w.db.Begin()
	if err != nil {
		return err
	}
	
	stmt, err := txn.Prepare(pq.CopyIn("audit_log", "trace_id", "org_id", "endpoint", "decision", "backend_served_by", "status_code", "latency_ms", "cost_usd"))
	if err != nil {
		txn.Rollback()
		return err
	}
	
	for _, rec := range batch {
		_, err = stmt.Exec(rec.TraceID, rec.OrgID, rec.Endpoint, rec.Decision, rec.BackendServedBy, rec.StatusCode, rec.LatencyMs, rec.CostUSD)
		if err != nil {
			stmt.Close()
			txn.Rollback()
			return err
		}
	}
	
	_, err = stmt.Exec()
	if err != nil {
		stmt.Close()
		txn.Rollback()
		return err
	}
	
	err = stmt.Close()
	if err != nil {
		txn.Rollback()
		return err
	}
	
	return txn.Commit()
}
