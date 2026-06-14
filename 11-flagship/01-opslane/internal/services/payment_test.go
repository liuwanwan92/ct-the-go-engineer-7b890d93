package services

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/db"
	"github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/models"
	paymentflow "github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/payment"
)

func TestPaymentServiceSettlesPaymentAndMarksOrderPaid(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPending,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{
		results: []paymentflow.GatewayResult{{Status: models.PaymentStatusSettled}},
	}, PaymentServiceOptions{GatewayTimeout: time.Second, MaxAttempts: 1})

	result, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_123",
		AmountCents:       2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}

	if !result.Created {
		t.Fatal("Created = false, want true")
	}
	if result.Payment.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled", result.Payment.Status)
	}
	order, err := orders.GetOrderByID(context.Background(), 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}
}

func TestPaymentServiceReturnsExistingPaymentForDuplicateProviderReference(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPaid,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           101,
		Status:            models.PaymentStatusSettled,
		ProviderReference: "pay_123",
		AmountCents:       2500,
	})
	gateway := &stubPaymentGateway{}
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), gateway, PaymentServiceOptions{})

	result, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_123",
		AmountCents:       2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}

	if result.Created {
		t.Fatal("Created = true, want false")
	}
	if result.Payment.ID != 501 {
		t.Fatalf("payment id = %d, want 501", result.Payment.ID)
	}
	if gateway.calls != 0 {
		t.Fatalf("gateway calls = %d, want 0", gateway.calls)
	}
}

func TestPaymentServiceKeepsPendingPaymentWhenGatewayTimesOut(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPending,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{
		err: paymentflow.ErrGatewayTimeout,
	}, PaymentServiceOptions{GatewayTimeout: time.Second, MaxAttempts: 1})

	result, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_timeout",
		AmountCents:       2500,
	})
	if !errors.Is(err, paymentflow.ErrGatewayTimeout) {
		t.Fatalf("ProcessPayment error = %v, want ErrGatewayTimeout", err)
	}
	if result.Payment.Status != models.PaymentStatusPending {
		t.Fatalf("payment status = %q, want pending", result.Payment.Status)
	}

	order, err := orders.GetOrderByID(context.Background(), 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusProcessing {
		t.Fatalf("order status = %q, want processing", order.Status)
	}
}

func TestPaymentServiceReconcilePaymentSettlesTimedOutPayment(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusProcessing,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           101,
		Status:            models.PaymentStatusPending,
		ProviderReference: "pay_timeout",
		AmountCents:       2500,
	})
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{}, PaymentServiceOptions{})

	updated, err := service.ReconcilePayment(context.Background(), ReconcilePaymentInput{
		TenantID:          7,
		ProviderReference: "pay_timeout",
		Status:            models.PaymentStatusSettled,
	})
	if err != nil {
		t.Fatalf("ReconcilePayment returned error: %v", err)
	}
	if updated.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled", updated.Status)
	}

	order, err := orders.GetOrderByID(context.Background(), 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}
}

func TestPaymentServiceRejectsProviderReferenceReusedForDifferentOrder(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPending,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           202,
		Status:            models.PaymentStatusSettled,
		ProviderReference: "pay_123",
		AmountCents:       2500,
	})
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{}, PaymentServiceOptions{})

	_, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_123",
		AmountCents:       2500,
	})
	if !errors.Is(err, ErrInvalidPayment) {
		t.Fatalf("ProcessPayment error = %v, want ErrInvalidPayment", err)
	}
}

type stubPaymentGateway struct {
	results []paymentflow.GatewayResult
	err     error
	calls   int
}

func (g *stubPaymentGateway) Charge(context.Context, paymentflow.GatewayRequest) (paymentflow.GatewayResult, error) {
	g.calls++
	if g.err != nil {
		return paymentflow.GatewayResult{}, g.err
	}
	if len(g.results) == 0 {
		return paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, nil
	}

	result := g.results[0]
	g.results = g.results[1:]
	return result, nil
}

type stubPaymentRepository struct {
	payments    map[string]models.Payment
	nextID      int64
	createErr   error
	createHook  func(*models.Payment)
	updateErr   error
	createCalls int
	updateCalls int
}

func newStubPaymentRepository() *stubPaymentRepository {
	return &stubPaymentRepository{
		payments: make(map[string]models.Payment),
		nextID:   501,
	}
}

func (r *stubPaymentRepository) CreatePayment(_ context.Context, payment *models.Payment) error {
	r.createCalls++
	if r.createHook != nil {
		r.createHook(payment)
	}
	if r.createErr != nil {
		return r.createErr
	}

	key := r.makeKey(payment.TenantID, payment.ProviderReference)
	if _, ok := r.payments[key]; ok {
		return db.ErrDuplicateValue
	}

	payment.ID = r.nextID
	r.nextID++
	now := time.Now().UTC()
	payment.CreatedAt = now
	payment.UpdatedAt = now
	r.seedPayment(*payment)
	return nil
}

func (r *stubPaymentRepository) GetPaymentByProviderReference(_ context.Context, tenantID int64, providerReference string) (models.Payment, error) {
	payment, ok := r.payments[r.makeKey(tenantID, providerReference)]
	if !ok {
		return models.Payment{}, sql.ErrNoRows
	}

	return payment, nil
}

func (r *stubPaymentRepository) UpdatePaymentStatus(_ context.Context, tenantID int64, providerReference string, status models.PaymentStatus, failureReason string) (models.Payment, error) {
	r.updateCalls++
	if r.updateErr != nil {
		return models.Payment{}, r.updateErr
	}

	key := r.makeKey(tenantID, providerReference)
	payment, ok := r.payments[key]
	if !ok {
		return models.Payment{}, sql.ErrNoRows
	}

	payment.Status = status
	payment.FailureReason = failureReason
	payment.UpdatedAt = time.Now().UTC()
	r.seedPayment(payment)
	return payment, nil
}

func (r *stubPaymentRepository) seedPayment(payment models.Payment) {
	if payment.CreatedAt.IsZero() {
		payment.CreatedAt = time.Now().UTC()
	}
	if payment.UpdatedAt.IsZero() {
		payment.UpdatedAt = payment.CreatedAt
	}
	r.payments[r.makeKey(payment.TenantID, payment.ProviderReference)] = payment
}

func (r *stubPaymentRepository) makeKey(tenantID int64, providerReference string) string {
	return fmt.Sprintf("%d::%s", tenantID, providerReference)
}

func TestPaymentServiceProcessPaymentReturnsPartialStateAfterCrash(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusProcessing,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           101,
		Status:            models.PaymentStatusPending,
		ProviderReference: "pay_crash",
		AmountCents:       2500,
	})
	gateway := &stubPaymentGateway{}
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), gateway, PaymentServiceOptions{})

	result, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_crash",
		AmountCents:       2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}

	if result.Created {
		t.Fatal("Created = true, want false")
	}
	if result.Payment.ID != 501 {
		t.Fatalf("payment id = %d, want 501", result.Payment.ID)
	}
	if result.Payment.Status != models.PaymentStatusPending {
		t.Fatalf("payment status = %q, want pending", result.Payment.Status)
	}
	if gateway.calls != 0 {
		t.Fatalf("gateway calls = %d, want 0", gateway.calls)
	}

	order, err := orders.GetOrderByID(context.Background(), 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusProcessing {
		t.Fatalf("order status = %q, want processing", order.Status)
	}
}

func TestPaymentServiceCreatePaymentRaceFallsBackToExisting(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPending,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.createHook = func(p *models.Payment) {
		payments.seedPayment(models.Payment{
			ID:                501,
			TenantID:          p.TenantID,
			OrderID:           p.OrderID,
			Status:            models.PaymentStatusPending,
			ProviderReference: p.ProviderReference,
			AmountCents:       p.AmountCents,
		})
	}
	gateway := &stubPaymentGateway{}
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), gateway, PaymentServiceOptions{})

	result, err := service.ProcessPayment(context.Background(), paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_race",
		AmountCents:       2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}

	if result.Created {
		t.Fatal("Created = true, want false")
	}
	if result.Payment.ID != 501 {
		t.Fatalf("payment id = %d, want 501", result.Payment.ID)
	}
	if gateway.calls != 0 {
		t.Fatalf("gateway calls = %d, want 0", gateway.calls)
	}
	if payments.createCalls != 1 {
		t.Fatalf("create calls = %d, want 1", payments.createCalls)
	}
}

func TestPaymentServiceConcurrentProcessPaymentSettlesOnce(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPending,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	gateway := &stubPaymentGateway{
		results: []paymentflow.GatewayResult{{Status: models.PaymentStatusSettled}},
	}

	var mu sync.Mutex
	lp := &lockedPaymentRepo{mu: &mu, inner: payments}
	lo := &lockedOrderRepo{mu: &mu, inner: orders}
	lg := &lockedGateway{mu: &mu, inner: gateway}
	li := &lockedInventory{mu: &mu, inner: &stubInventoryCoordinator{}}

	service := NewPaymentService(lp, lo, NewOrderService(lo, li), lg,
		PaymentServiceOptions{GatewayTimeout: time.Second, MaxAttempts: 1})

	job := paymentflow.Job{
		TenantID:          7,
		OrderID:           101,
		ProviderReference: "pay_concurrent",
		AmountCents:       2500,
	}

	const workers = 3
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			_, errs[i] = service.ProcessPayment(context.Background(), job)
		}()
	}

	close(barrier)
	wg.Wait()

	successCount := 0
	for i := 0; i < workers; i++ {
		if errs[i] == nil {
			successCount++
		}
	}
	if successCount == 0 {
		t.Fatalf("all calls failed: %v", errs)
	}

	mu.Lock()
	gatewayCalls := gateway.calls
	p, _ := payments.GetPaymentByProviderReference(context.Background(), 7, "pay_concurrent")
	o, _ := orders.GetOrderByID(context.Background(), 7, 101)
	mu.Unlock()

	if gatewayCalls != 1 {
		t.Fatalf("gateway calls = %d, want 1", gatewayCalls)
	}
	if p.Status != models.PaymentStatusSettled {
		t.Fatalf("final payment status = %q, want settled", p.Status)
	}
	if o.Status != models.OrderStatusPaid {
		t.Fatalf("final order status = %q, want paid", o.Status)
	}
}

func TestPaymentServiceReconcileIdempotentForSameFinalStatus(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPaid,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           101,
		Status:            models.PaymentStatusSettled,
		ProviderReference: "pay_idem",
		AmountCents:       2500,
	})
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{}, PaymentServiceOptions{})

	updated, err := service.ReconcilePayment(context.Background(), ReconcilePaymentInput{
		TenantID:          7,
		ProviderReference: "pay_idem",
		Status:            models.PaymentStatusSettled,
	})
	if err != nil {
		t.Fatalf("ReconcilePayment returned error: %v", err)
	}
	if updated.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled", updated.Status)
	}

	order, err := orders.GetOrderByID(context.Background(), 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}
}

func TestPaymentServiceReconcileRejectsConflictingFinalStatus(t *testing.T) {
	t.Parallel()

	orders := newStubOrderRepository()
	orders.seedOrder(models.Order{
		ID:             101,
		TenantID:       7,
		UserID:         42,
		Status:         models.OrderStatusPaid,
		TotalCents:     2500,
		Currency:       "USD",
		IdempotencyKey: "checkout-123",
	})
	payments := newStubPaymentRepository()
	payments.seedPayment(models.Payment{
		ID:                501,
		TenantID:          7,
		OrderID:           101,
		Status:            models.PaymentStatusSettled,
		ProviderReference: "pay_conflict",
		AmountCents:       2500,
	})
	service := NewPaymentService(payments, orders, NewOrderService(orders, &stubInventoryCoordinator{}), &stubPaymentGateway{}, PaymentServiceOptions{})

	_, err := service.ReconcilePayment(context.Background(), ReconcilePaymentInput{
		TenantID:          7,
		ProviderReference: "pay_conflict",
		Status:            models.PaymentStatusFailed,
	})
	if err == nil {
		t.Fatal("ReconcilePayment error = nil, want rejection of conflicting final status")
	}

	p, _ := payments.GetPaymentByProviderReference(context.Background(), 7, "pay_conflict")
	if p.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled (unchanged)", p.Status)
	}
}

type lockedPaymentRepo struct {
	mu    *sync.Mutex
	inner *stubPaymentRepository
}

func (r *lockedPaymentRepo) CreatePayment(ctx context.Context, p *models.Payment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.CreatePayment(ctx, p)
}

func (r *lockedPaymentRepo) GetPaymentByProviderReference(ctx context.Context, tenantID int64, ref string) (models.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.GetPaymentByProviderReference(ctx, tenantID, ref)
}

func (r *lockedPaymentRepo) UpdatePaymentStatus(ctx context.Context, tenantID int64, ref string, status models.PaymentStatus, reason string) (models.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.UpdatePaymentStatus(ctx, tenantID, ref, status, reason)
}

type lockedOrderRepo struct {
	mu    *sync.Mutex
	inner *stubOrderRepository
}

func (r *lockedOrderRepo) CreateOrder(ctx context.Context, o *models.Order) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.CreateOrder(ctx, o)
}

func (r *lockedOrderRepo) GetOrderByID(ctx context.Context, tenantID, orderID int64) (models.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.GetOrderByID(ctx, tenantID, orderID)
}

func (r *lockedOrderRepo) GetOrderByIdempotencyKey(ctx context.Context, tenantID int64, key string) (models.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.GetOrderByIdempotencyKey(ctx, tenantID, key)
}

func (r *lockedOrderRepo) UpdateOrderStatus(ctx context.Context, tenantID, orderID int64, status models.OrderStatus) (models.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inner.UpdateOrderStatus(ctx, tenantID, orderID, status)
}

type lockedGateway struct {
	mu    *sync.Mutex
	inner *stubPaymentGateway
}

func (g *lockedGateway) Charge(ctx context.Context, req paymentflow.GatewayRequest) (paymentflow.GatewayResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inner.Charge(ctx, req)
}

type lockedInventory struct {
	mu    *sync.Mutex
	inner *stubInventoryCoordinator
}

func (c *lockedInventory) Reserve(ctx context.Context, r InventoryReservation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inner.Reserve(ctx, r)
}

func (c *lockedInventory) Release(ctx context.Context, r InventoryReservation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inner.Release(ctx, r)
}
