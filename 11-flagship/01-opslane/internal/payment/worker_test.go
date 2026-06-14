package payment

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWorkerProcessesJobsUntilQueueCloses(t *testing.T) {
	t.Parallel()

	jobs := make(chan Job, 2)
	jobs <- Job{TenantID: 7, OrderID: 101, ProviderReference: "pay_1", AmountCents: 2500}
	jobs <- Job{TenantID: 7, OrderID: 102, ProviderReference: "pay_2", AmountCents: 4000}
	close(jobs)

	processed := 0
	worker := NewWorker(jobs, func(context.Context, Job) error {
		processed++
		return nil
	})

	if err := worker.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if processed != 2 {
		t.Fatalf("processed = %d, want 2", processed)
	}
}

func TestWorkerReturnsHandlerError(t *testing.T) {
	t.Parallel()

	handlerErr := errors.New("gateway down")
	jobs := make(chan Job, 1)
	jobs <- Job{TenantID: 7, OrderID: 101, ProviderReference: "pay_1", AmountCents: 2500}
	close(jobs)

	worker := NewWorker(jobs, func(context.Context, Job) error {
		return handlerErr
	})

	err := worker.Run(context.Background())
	if !errors.Is(err, handlerErr) {
		t.Fatalf("Run error = %v, want handlerErr", err)
	}
}

func TestWorkerStopsOnContextCancellationMidJob(t *testing.T) {
	t.Parallel()

	handlerStarted := make(chan struct{})
	jobs := make(chan Job, 1)
	jobs <- Job{TenantID: 7, OrderID: 101, ProviderReference: "pay_1", AmountCents: 2500}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	worker := NewWorker(jobs, func(ctx context.Context, _ Job) error {
		close(handlerStarted)
		<-ctx.Done()
		return ctx.Err()
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- worker.Run(ctx)
	}()

	<-handlerStarted
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker to stop")
	}
}

func TestWorkerSecondRunOnSameJobCallsHandlerAgain(t *testing.T) {
	t.Parallel()

	var calls int
	handler := func(_ context.Context, _ Job) error {
		calls++
		return nil
	}

	job := Job{TenantID: 7, OrderID: 101, ProviderReference: "pay_1", AmountCents: 2500}

	jobs1 := make(chan Job, 1)
	jobs1 <- job
	close(jobs1)
	if err := NewWorker(jobs1, handler).Run(context.Background()); err != nil {
		t.Fatalf("first Run returned error: %v", err)
	}

	jobs2 := make(chan Job, 1)
	jobs2 <- job
	close(jobs2)
	if err := NewWorker(jobs2, handler).Run(context.Background()); err != nil {
		t.Fatalf("second Run returned error: %v", err)
	}

	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}
