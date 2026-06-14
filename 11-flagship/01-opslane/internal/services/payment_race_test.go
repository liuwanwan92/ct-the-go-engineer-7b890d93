package services

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/db"
	"github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/models"
	paymentflow "github.com/swe-labs/the-go-engineer/11-flagship/01-opslane/internal/payment"
)

// ─── Barrier helper ────────────────────────────────────────────────────────────

// rendezvous blocks N goroutines until all have arrived, then releases all
// simultaneously. Used to create deterministic interleavings without time.Sleep.
type rendezvous struct {
	wg sync.WaitGroup
}

func newRendezvous(n int) *rendezvous {
	r := &rendezvous{}
	r.wg.Add(n)
	return r
}

func (r *rendezvous) arriveAndWait() {
	r.wg.Done()
	r.wg.Wait()
}

// ─── Concurrent-safe stub order repository ─────────────────────────────────────

type orderUpdateCall struct {
	orderID int64
	from    models.OrderStatus
	to      models.OrderStatus
}

type concurrentStubOrderRepository struct {
	mu          sync.Mutex
	ordersByID  map[int64]models.Order
	ordersByKey map[string]models.Order
	nextID      int64

	// conditionalUpdateErr fires before the lock. Return non-nil to reject the update.
	conditionalUpdateErr func(orderID int64, status models.OrderStatus) error

	// beforeUpdate fires before the lock is acquired, so it can safely block on a barrier.
	beforeUpdate func(orderID int64, status models.OrderStatus)

	muUpdateCalls sync.Mutex
	updateCalls   []orderUpdateCall
}

func newConcurrentStubOrderRepository() *concurrentStubOrderRepository {
	return &concurrentStubOrderRepository{
		ordersByID:  make(map[int64]models.Order),
		ordersByKey: make(map[string]models.Order),
		nextID:      101,
	}
}

func (r *concurrentStubOrderRepository) CreateOrder(_ context.Context, order *models.Order) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := r.makeKey(order.TenantID, order.IdempotencyKey)
	if _, ok := r.ordersByKey[key]; ok {
		return db.ErrDuplicateValue
	}

	order.ID = r.nextID
	r.nextID++
	now := time.Now().UTC()
	order.CreatedAt = now
	order.UpdatedAt = now
	r.seedOrderLocked(*order)
	return nil
}

func (r *concurrentStubOrderRepository) GetOrderByID(_ context.Context, tenantID, orderID int64) (models.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	order, ok := r.ordersByID[orderID]
	if !ok || order.TenantID != tenantID {
		return models.Order{}, sql.ErrNoRows
	}
	return order, nil
}

func (r *concurrentStubOrderRepository) GetOrderByIdempotencyKey(_ context.Context, tenantID int64, idempotencyKey string) (models.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	order, ok := r.ordersByKey[r.makeKey(tenantID, idempotencyKey)]
	if !ok {
		return models.Order{}, sql.ErrNoRows
	}
	return order, nil
}

func (r *concurrentStubOrderRepository) UpdateOrderStatus(_ context.Context, tenantID, orderID int64, status models.OrderStatus) (models.Order, error) {
	// Hooks fire before the lock so they can safely block on barriers.
	if r.beforeUpdate != nil {
		r.beforeUpdate(orderID, status)
	}
	if r.conditionalUpdateErr != nil {
		if err := r.conditionalUpdateErr(orderID, status); err != nil {
			return models.Order{}, err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	order, ok := r.ordersByID[orderID]
	if !ok || order.TenantID != tenantID {
		return models.Order{}, sql.ErrNoRows
	}

	from := order.Status
	order.Status = status
	order.UpdatedAt = time.Now().UTC()
	r.seedOrderLocked(order)

	r.muUpdateCalls.Lock()
	r.updateCalls = append(r.updateCalls, orderUpdateCall{orderID: orderID, from: from, to: status})
	r.muUpdateCalls.Unlock()

	return order, nil
}

func (r *concurrentStubOrderRepository) seedOrder(order models.Order) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seedOrderLocked(order)
}

func (r *concurrentStubOrderRepository) seedOrderLocked(order models.Order) {
	if order.CreatedAt.IsZero() {
		order.CreatedAt = time.Now().UTC()
	}
	if order.UpdatedAt.IsZero() {
		order.UpdatedAt = order.CreatedAt
	}
	r.ordersByID[order.ID] = order
	r.ordersByKey[r.makeKey(order.TenantID, order.IdempotencyKey)] = order
}

func (r *concurrentStubOrderRepository) makeKey(tenantID int64, idempotencyKey string) string {
	return fmt.Sprintf("%d::%s", tenantID, idempotencyKey)
}

// ─── Concurrent-safe stub payment repository ───────────────────────────────────

type concurrentStubPaymentRepository struct {
	mu       sync.Mutex
	payments map[string]models.Payment
	nextID   int64

	updateErr error

	createCount atomic.Int64
	updateCount atomic.Int64
}

func newConcurrentStubPaymentRepository() *concurrentStubPaymentRepository {
	return &concurrentStubPaymentRepository{
		payments: make(map[string]models.Payment),
		nextID:   501,
	}
}

func (r *concurrentStubPaymentRepository) CreatePayment(_ context.Context, payment *models.Payment) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.createCount.Add(1)

	key := r.makeKey(payment.TenantID, payment.ProviderReference)
	if _, ok := r.payments[key]; ok {
		return db.ErrDuplicateValue
	}

	payment.ID = r.nextID
	r.nextID++
	now := time.Now().UTC()
	payment.CreatedAt = now
	payment.UpdatedAt = now
	r.seedPaymentLocked(*payment)
	return nil
}

func (r *concurrentStubPaymentRepository) GetPaymentByProviderReference(_ context.Context, tenantID int64, providerReference string) (models.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	payment, ok := r.payments[r.makeKey(tenantID, providerReference)]
	if !ok {
		return models.Payment{}, sql.ErrNoRows
	}
	return payment, nil
}

func (r *concurrentStubPaymentRepository) UpdatePaymentStatus(_ context.Context, tenantID int64, providerReference string, status models.PaymentStatus, failureReason string) (models.Payment, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.updateCount.Add(1)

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
	r.seedPaymentLocked(payment)
	return payment, nil
}

func (r *concurrentStubPaymentRepository) seedPayment(payment models.Payment) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seedPaymentLocked(payment)
}

func (r *concurrentStubPaymentRepository) seedPaymentLocked(payment models.Payment) {
	if payment.CreatedAt.IsZero() {
		payment.CreatedAt = time.Now().UTC()
	}
	if payment.UpdatedAt.IsZero() {
		payment.UpdatedAt = payment.CreatedAt
	}
	r.payments[r.makeKey(payment.TenantID, payment.ProviderReference)] = payment
}

func (r *concurrentStubPaymentRepository) makeKey(tenantID int64, providerReference string) string {
	return fmt.Sprintf("%d::%s", tenantID, providerReference)
}

// ─── Concurrent-safe stub payment gateway ──────────────────────────────────────

type concurrentStubPaymentGateway struct {
	mu     sync.Mutex
	result paymentflow.GatewayResult
	err    error

	callCount atomic.Int64

	// beforeCharge fires before each Charge call (before lock acquisition).
	// It can block on a barrier to synchronize multiple goroutines.
	beforeCharge func()
}

func (g *concurrentStubPaymentGateway) Charge(ctx context.Context, _ paymentflow.GatewayRequest) (paymentflow.GatewayResult, error) {
	g.callCount.Add(1)

	if g.beforeCharge != nil {
		g.beforeCharge()
	}

	if err := ctx.Err(); err != nil {
		return paymentflow.GatewayResult{}, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.err != nil {
		return paymentflow.GatewayResult{}, g.err
	}
	return g.result, nil
}

// ─── Concurrent-safe stub inventory coordinator ────────────────────────────────

type concurrentStubInventoryCoordinator struct {
	reserveCnt atomic.Int64
	releaseCnt atomic.Int64
}

func (s *concurrentStubInventoryCoordinator) Reserve(_ context.Context, _ InventoryReservation) error {
	s.reserveCnt.Add(1)
	return nil
}

func (s *concurrentStubInventoryCoordinator) Release(_ context.Context, _ InventoryReservation) error {
	s.releaseCnt.Add(1)
	return nil
}

// ─── Test environment factory ──────────────────────────────────────────────────

type raceTestEnv struct {
	orders    *concurrentStubOrderRepository
	payments  *concurrentStubPaymentRepository
	gateway   *concurrentStubPaymentGateway
	inventory *concurrentStubInventoryCoordinator
	service   *PaymentService
}

func newRaceTestEnv(gatewayResult paymentflow.GatewayResult, maxAttempts int) *raceTestEnv {
	orders := newConcurrentStubOrderRepository()
	payments := newConcurrentStubPaymentRepository()
	gateway := &concurrentStubPaymentGateway{result: gatewayResult}
	inventory := &concurrentStubInventoryCoordinator{}

	orderSvc := NewOrderService(orders, inventory)
	svc := NewPaymentService(payments, orders, orderSvc, gateway, PaymentServiceOptions{
		GatewayTimeout: 2 * time.Second,
		MaxAttempts:    maxAttempts,
	})

	return &raceTestEnv{
		orders:    orders,
		payments:  payments,
		gateway:   gateway,
		inventory: inventory,
		service:   svc,
	}
}

type processResult struct {
	ref string
	res ProcessPaymentResult
	err error
}

// ─── Category A: Duplicate Event / Redelivery ──────────────────────────────────

func TestConcurrentProcessPaymentSameProviderReferenceChargesOnce(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []processResult

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, e := env.service.ProcessPayment(ctx, paymentflow.Job{
				TenantID: 7, OrderID: 101,
				ProviderReference: "pay_123", AmountCents: 2500,
			})
			mu.Lock()
			results = append(results, processResult{ref: "pay_123", res: r, err: e})
			mu.Unlock()
		}()
	}

	wg.Wait()

	if env.gateway.callCount.Load() != 1 {
		t.Fatalf("gateway callCount = %d, want 1 (idempotency must prevent duplicate charge)", env.gateway.callCount.Load())
	}

	var created, replayed int
	for _, r := range results {
		if r.err != nil {
			// One goroutine may get a sync error if the other is mid-flight;
			// that's acceptable as long as the gateway was only charged once.
			continue
		}
		if r.res.Created {
			created++
		} else {
			replayed++
		}
	}

	if created != 1 {
		t.Fatalf("created results = %d, want 1", created)
	}
	if replayed != 1 {
		t.Fatalf("replayed results = %d, want 1", replayed)
	}

	order, err := env.orders.GetOrderByID(ctx, 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}

	payment, err := env.payments.GetPaymentByProviderReference(ctx, 7, "pay_123")
	if err != nil {
		t.Fatalf("GetPaymentByProviderReference returned error: %v", err)
	}
	if payment.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled", payment.Status)
	}
}

func TestProcessPaymentReplayedAfterSettlementReturnsExistingPayment(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPaid, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})
	env.payments.seedPayment(models.Payment{
		ID: 501, TenantID: 7, OrderID: 101,
		Status: models.PaymentStatusSettled, ProviderReference: "pay_123",
		AmountCents: 2500,
	})

	ctx := context.Background()
	result, err := env.service.ProcessPayment(ctx, paymentflow.Job{
		TenantID: 7, OrderID: 101,
		ProviderReference: "pay_123", AmountCents: 2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}

	if result.Created {
		t.Fatal("Created = true, want false for replayed payment")
	}
	if result.Payment.ID != 501 {
		t.Fatalf("payment id = %d, want 501", result.Payment.ID)
	}
	if result.Payment.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled", result.Payment.Status)
	}
	if env.gateway.callCount.Load() != 0 {
		t.Fatalf("gateway callCount = %d, want 0", env.gateway.callCount.Load())
	}
	if !result.Trace.DuplicateDetected {
		t.Fatal("Trace.DuplicateDetected = false, want true")
	}
}

// ─── Category B: Worker Mid-Process Exit ───────────────────────────────────────

func TestCrashBetweenPaymentSettlementAndOrderTransitionLeavesInconsistentState(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})

	// Fail the first attempt to transition order to "paid" (simulates crash after
	// the gateway succeeded and payment was updated).
	var paidAttempts atomic.Int64
	env.orders.conditionalUpdateErr = func(orderID int64, status models.OrderStatus) error {
		if status == models.OrderStatusPaid {
			if paidAttempts.Add(1) == 1 {
				return errors.New("simulated crash: cannot persist order paid")
			}
		}
		return nil
	}

	ctx := context.Background()
	result, err := env.service.ProcessPayment(ctx, paymentflow.Job{
		TenantID: 7, OrderID: 101,
		ProviderReference: "pay_crash", AmountCents: 2500,
	})

	// Phase 1: ProcessPayment fails because order transition to paid fails.
	if err == nil {
		t.Fatal("ProcessPayment error = nil, want failure after simulated crash")
	}
	if !strings.Contains(err.Error(), "simulated crash") {
		t.Fatalf("ProcessPayment error = %v, want simulated crash error", err)
	}

	// Payment should be settled (UpdatePaymentStatus succeeded before the crash).
	payment, paymentErr := env.payments.GetPaymentByProviderReference(ctx, 7, "pay_crash")
	if paymentErr != nil {
		t.Fatalf("GetPaymentByProviderReference returned error: %v", paymentErr)
	}
	if payment.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status = %q, want settled (gateway succeeded before crash)", payment.Status)
	}

	// Order should be stuck at processing (TransitionOrder to paid failed).
	order, orderErr := env.orders.GetOrderByID(ctx, 7, 101)
	if orderErr != nil {
		t.Fatalf("GetOrderByID returned error: %v", orderErr)
	}
	if order.Status != models.OrderStatusProcessing {
		t.Fatalf("order status = %q, want processing (crash before paid transition)", order.Status)
	}

	// Trace should show the step where it failed.
	if result.Trace.GatewayAttempts != 1 {
		t.Fatalf("Trace.GatewayAttempts = %d, want 1", result.Trace.GatewayAttempts)
	}
	hasUpdatePaymentStep := false
	for _, step := range result.Trace.Steps {
		if step == "update_payment_status" {
			hasUpdatePaymentStep = true
		}
	}
	if !hasUpdatePaymentStep {
		t.Fatalf("Trace.Steps missing update_payment_status: got %v", result.Trace.Steps)
	}

	// Phase 2: ReconcilePayment recovers the inconsistent state.
	updated, reconcileErr := env.service.ReconcilePayment(ctx, ReconcilePaymentInput{
		TenantID: 7, ProviderReference: "pay_crash",
		Status: models.PaymentStatusSettled,
	})
	if reconcileErr != nil {
		t.Fatalf("ReconcilePayment returned error: %v", reconcileErr)
	}
	if updated.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status after reconcile = %q, want settled", updated.Status)
	}

	order, orderErr = env.orders.GetOrderByID(ctx, 7, 101)
	if orderErr != nil {
		t.Fatalf("GetOrderByID after reconcile returned error: %v", orderErr)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status after reconcile = %q, want paid", order.Status)
	}
}

func TestContextCancellationDuringGatewayCallLeavesPendingPaymentAndProcessingOrder(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})

	ctx, cancel := context.WithCancel(context.Background())
	env.gateway.beforeCharge = func() {
		cancel() // Cancel context while gateway is "in-flight"
	}

	result, err := env.service.ProcessPayment(ctx, paymentflow.Job{
		TenantID: 7, OrderID: 101,
		ProviderReference: "pay_cancel", AmountCents: 2500,
	})
	if err == nil {
		t.Fatal("ProcessPayment error = nil, want failure after context cancellation")
	}

	// Payment should remain pending (UpdatePaymentStatus was never called).
	bgCtx := context.Background()
	payment, paymentErr := env.payments.GetPaymentByProviderReference(bgCtx, 7, "pay_cancel")
	if paymentErr != nil {
		t.Fatalf("GetPaymentByProviderReference returned error: %v", paymentErr)
	}
	if payment.Status != models.PaymentStatusPending {
		t.Fatalf("payment status = %q, want pending (no gateway result applied)", payment.Status)
	}

	// Order should be processing (moveOrderToProcessing succeeded before gateway call).
	order, orderErr := env.orders.GetOrderByID(bgCtx, 7, 101)
	if orderErr != nil {
		t.Fatalf("GetOrderByID returned error: %v", orderErr)
	}
	if order.Status != models.OrderStatusProcessing {
		t.Fatalf("order status = %q, want processing (moved before gateway call)", order.Status)
	}

	if env.gateway.callCount.Load() != 1 {
		t.Fatalf("gateway callCount = %d, want 1", env.gateway.callCount.Load())
	}
	if result.Trace.GatewayAttempts != 1 {
		t.Fatalf("Trace.GatewayAttempts = %d, want 1", result.Trace.GatewayAttempts)
	}

	// Trace should show move_order_to_processing but not update_payment_status.
	hasMoveStep := false
	hasUpdateStep := false
	for _, step := range result.Trace.Steps {
		if step == "move_order_to_processing" {
			hasMoveStep = true
		}
		if step == "update_payment_status" {
			hasUpdateStep = true
		}
	}
	if !hasMoveStep {
		t.Fatalf("Trace.Steps missing move_order_to_processing: got %v", result.Trace.Steps)
	}
	if hasUpdateStep {
		t.Fatalf("Trace.Steps should not contain update_payment_status after cancellation: got %v", result.Trace.Steps)
	}
}

// ─── Category C: Concurrent Order Grab (TOCTOU Race) ───────────────────────────

// BUG: This test documents the double-settlement vulnerability.
// When two ProcessPayment calls arrive with different ProviderReferences
// for the same order, both bypass the idempotency check (keyed on
// ProviderReference), both create payments, and both charge the gateway.
//
// Root cause: no optimistic locking on UpdateOrderStatus and no
// atomic CAS on the order status during moveOrderToProcessing.
//
// EXPECTED (buggy): gateway.callCount == 2, two payments created
// DESIRED (fixed):  gateway.callCount == 1, one payment, second call rejected
//
// When the fix lands (e.g., optimistic locking or order-level mutex),
// update this test to assert callCount == 1 and one Created==false result.
func TestConcurrentProcessPaymentDifferentProviderReferencesDoubleCharges(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Both goroutines must reach the gateway before either proceeds past it.
	barrier := newRendezvous(2)
	env.gateway.beforeCharge = func() {
		barrier.arriveAndWait()
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var results []processResult

	for _, ref := range []string{"pay_A", "pay_B"} {
		wg.Add(1)
		go func(providerRef string) {
			defer wg.Done()
			r, e := env.service.ProcessPayment(ctx, paymentflow.Job{
				TenantID: 7, OrderID: 101,
				ProviderReference: providerRef, AmountCents: 2500,
			})
			mu.Lock()
			results = append(results, processResult{ref: providerRef, res: r, err: e})
			mu.Unlock()
		}(ref)
	}

	wg.Wait()

	// Document the bug: gateway was charged twice for the same order.
	if env.gateway.callCount.Load() != 2 {
		t.Fatalf("gateway callCount = %d, want 2 (documenting double-settlement bug)", env.gateway.callCount.Load())
	}

	// Two distinct payments were created for the same order.
	if env.payments.createCount.Load() != 2 {
		t.Fatalf("payment createCount = %d, want 2 (both provider references created separate payments)", env.payments.createCount.Load())
	}

	// Both ProcessPayment calls succeeded (no error) — this is the bug.
	for _, r := range results {
		if r.err != nil {
			t.Fatalf("ProcessPayment(%s) returned unexpected error: %v", r.ref, r.err)
		}
	}

	// Final order state is paid (last-write-wins, not an error).
	order, err := env.orders.GetOrderByID(ctx, 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}
}

// TestTransitionOrderTOCTOURaceAllowsStaleRead documents the TOCTOU gap in
// TransitionOrder: two goroutines read the order as "pending", both validate
// their respective transitions, and both write — the second write overwrites
// the first because UpdateOrderStatus has no WHERE status = $expected guard.
func TestTransitionOrderTOCTOURaceAllowsStaleRead(t *testing.T) {
	t.Parallel()

	orders := newConcurrentStubOrderRepository()
	orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})
	inventory := &concurrentStubInventoryCoordinator{}

	orderSvcA := NewOrderService(orders, inventory)
	orderSvcB := NewOrderService(orders, inventory)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	barrier := newRendezvous(2)

	// Goroutine A tries pending → processing.
	// Goroutine B tries pending → failed.
	// Both read the order as "pending" and both validate successfully.
	// The barrier ensures both reach UpdateOrderStatus before either writes.
	orders.beforeUpdate = func(_ int64, _ models.OrderStatus) {
		barrier.arriveAndWait()
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	type transitionResult struct {
		label string
		order models.Order
		err   error
	}
	var results []transitionResult

	wg.Add(2)
	go func() {
		defer wg.Done()
		o, e := orderSvcA.TransitionOrder(ctx, TransitionOrderRequest{
			TenantID: 7, OrderID: 101, Status: models.OrderStatusProcessing,
		})
		mu.Lock()
		results = append(results, transitionResult{label: "processing", order: o, err: e})
		mu.Unlock()
	}()
	go func() {
		defer wg.Done()
		o, e := orderSvcB.TransitionOrder(ctx, TransitionOrderRequest{
			TenantID: 7, OrderID: 101, Status: models.OrderStatusFailed,
		})
		mu.Lock()
		results = append(results, transitionResult{label: "failed", order: o, err: e})
		mu.Unlock()
	}()

	wg.Wait()

	// Both transitions succeed — this documents the TOCTOU bug.
	// In a correct system, the second should fail because the order is no longer
	// in the status the caller validated against.
	var successCount int
	for _, r := range results {
		if r.err == nil {
			successCount++
		}
	}
	if successCount != 2 {
		t.Fatalf("successful transitions = %d, want 2 (documenting TOCTOU gap where both stale reads pass)", successCount)
	}

	// Both updates went through.
	orders.muUpdateCalls.Lock()
	calls := make([]orderUpdateCall, len(orders.updateCalls))
	copy(calls, orders.updateCalls)
	orders.muUpdateCalls.Unlock()

	if len(calls) != 2 {
		t.Fatalf("updateCalls = %d, want 2", len(calls))
	}

	// At least one update had a "from" status that differs from what the caller
	// validated against (both callers saw "pending", but by the time the second
	// wrote, the first had already changed it).
	staleReadDetected := false
	for _, c := range calls {
		if c.from != models.OrderStatusPending {
			staleReadDetected = true
		}
	}
	if !staleReadDetected {
		t.Fatalf("expected at least one stale read in updateCalls: %+v (both updates should not have from=pending)", calls)
	}
}

// ─── Category D: Restart Scenarios ─────────────────────────────────────────────

func TestReplayAfterFullCompletionDoesNotRecharge(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusPending, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})

	ctx := context.Background()
	job := paymentflow.Job{
		TenantID: 7, OrderID: 101,
		ProviderReference: "pay_123", AmountCents: 2500,
	}

	// First call: full processing.
	r1, err := env.service.ProcessPayment(ctx, job)
	if err != nil {
		t.Fatalf("first ProcessPayment returned error: %v", err)
	}
	if !r1.Created {
		t.Fatal("first call: Created = false, want true")
	}
	if r1.Payment.Status != models.PaymentStatusSettled {
		t.Fatalf("first call: payment status = %q, want settled", r1.Payment.Status)
	}

	// Second call: idempotent replay.
	r2, err := env.service.ProcessPayment(ctx, job)
	if err != nil {
		t.Fatalf("second ProcessPayment returned error: %v", err)
	}
	if r2.Created {
		t.Fatal("second call: Created = true, want false")
	}
	if r2.Payment.ID != r1.Payment.ID {
		t.Fatalf("second call: payment id = %d, want %d (same payment)", r2.Payment.ID, r1.Payment.ID)
	}

	if env.gateway.callCount.Load() != 1 {
		t.Fatalf("gateway callCount = %d, want 1 (only first call should charge)", env.gateway.callCount.Load())
	}
	if !r2.Trace.DuplicateDetected {
		t.Fatal("second call: Trace.DuplicateDetected = false, want true")
	}

	order, err := env.orders.GetOrderByID(ctx, 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status = %q, want paid", order.Status)
	}
}

func TestReprocessPendingPaymentAfterSimulatedRestart(t *testing.T) {
	t.Parallel()

	env := newRaceTestEnv(paymentflow.GatewayResult{Status: models.PaymentStatusSettled}, 1)

	// Simulate crash recovery state: payment=pending, order=processing.
	env.orders.seedOrder(models.Order{
		ID: 101, TenantID: 7, UserID: 42,
		Status: models.OrderStatusProcessing, TotalCents: 2500,
		Currency: "USD", IdempotencyKey: "checkout-123",
	})
	env.payments.seedPayment(models.Payment{
		ID: 501, TenantID: 7, OrderID: 101,
		Status: models.PaymentStatusPending, ProviderReference: "pay_restart",
		AmountCents: 2500,
	})

	ctx := context.Background()

	// Phase 1: ProcessPayment with the same ProviderReference.
	// Should return the existing pending payment without re-charging.
	r, err := env.service.ProcessPayment(ctx, paymentflow.Job{
		TenantID: 7, OrderID: 101,
		ProviderReference: "pay_restart", AmountCents: 2500,
	})
	if err != nil {
		t.Fatalf("ProcessPayment returned error: %v", err)
	}
	if r.Created {
		t.Fatal("Created = true, want false (existing payment found)")
	}
	if r.Payment.Status != models.PaymentStatusPending {
		t.Fatalf("payment status = %q, want pending", r.Payment.Status)
	}
	if env.gateway.callCount.Load() != 0 {
		t.Fatalf("gateway callCount = %d, want 0 (pending payment should not re-charge)", env.gateway.callCount.Load())
	}
	if !r.Trace.DuplicateDetected {
		t.Fatal("Trace.DuplicateDetected = false, want true")
	}

	// Order should remain processing (syncPaymentToOrder returns nil for pending).
	order, err := env.orders.GetOrderByID(ctx, 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID returned error: %v", err)
	}
	if order.Status != models.OrderStatusProcessing {
		t.Fatalf("order status = %q, want processing", order.Status)
	}

	// Phase 2: ReconcilePayment completes the settlement.
	updated, reconcileErr := env.service.ReconcilePayment(ctx, ReconcilePaymentInput{
		TenantID: 7, ProviderReference: "pay_restart",
		Status: models.PaymentStatusSettled,
	})
	if reconcileErr != nil {
		t.Fatalf("ReconcilePayment returned error: %v", reconcileErr)
	}
	if updated.Status != models.PaymentStatusSettled {
		t.Fatalf("payment status after reconcile = %q, want settled", updated.Status)
	}

	order, err = env.orders.GetOrderByID(ctx, 7, 101)
	if err != nil {
		t.Fatalf("GetOrderByID after reconcile returned error: %v", err)
	}
	if order.Status != models.OrderStatusPaid {
		t.Fatalf("order status after reconcile = %q, want paid", order.Status)
	}
}
