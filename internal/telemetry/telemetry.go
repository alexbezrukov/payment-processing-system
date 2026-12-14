// Observability - трейсинг (OpenTelemetry) + метрики (Prometheus).
//
// Три столпа observability:
//   1. Logs  (zap)            - ЧТО произошло
//   2. Metrics (Prometheus)   - СКОЛЬКО раз и КАК БЫСТРО
//   3. Traces (OpenTelemetry) - ГДЕ ИМЕННО в цепочке сервисов
//
// Структура:
//   - New()          создаёт TracerProvider + MeterProvider + HTTP /metrics эндпоинт
//   - Metrics        предсозданные метрики - передавай везде где нужно записать
//   - HTTPMiddleware  оборачивает handler: каждый запрос -> span + latency

package telemetry

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Config - конфигурация telemetry.
type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string
	MetricsPort    string // ":8081" для api, ":8082" для processor
}

// Telemetry - центральный объект observability.
// Создаётся один раз в main(), передаётся во все компоненты.
type Telemetry struct {
	TracerProvider *sdktrace.TracerProvider
	MeterProvider  *sdkmetric.MeterProvider
	Metrics        *Metrics
	server         *http.Server
}

// Metrics - все Prometheus метрики.
// Собраны в одном месте: не создавай метрики в каждой функции,
// это дорого (lookup в registry при каждом вызове).
type Metrics struct {
	// Счётчики (Int64Counter)
	// Монотонно возрастают. В Prometheus: rate(metric[1m]) - скорость.

	// payments_created_total - каждый POST /payments
	PaymentsCreated metric.Int64Counter

	// payments_processed_total - каждый успешно обработанный платёж (processor)
	PaymentsProcessed metric.Int64Counter

	// payments_failed_total - платёж отклонён (gateway error)
	PaymentsFailed metric.Int64Counter

	// payments_duplicates_blocked_total - заблокировано idempotency key.
	// Counts prevented duplicate HTTP requests; it cannot prove gateway correctness.
	DuplicatesBlocked metric.Int64Counter

	// Гистограммы (Float64Histogram)
	// Хранят распределение. Позволяют считать p50/p95/p99.
	// НИКОГДА не используй average для latency - он скрывает выбросы.

	// payment_processing_duration_seconds - end-to-end latency:
	//   API: от получения HTTP запроса до записи в БД
	//   Processor: от чтения Kafka до завершения обработки
	ProcessingDuration metric.Float64Histogram
	HTTPDuration       metric.Float64Histogram
}

// New инициализирует telemetry.
// Запускает HTTP сервер /metrics на MetricsPort для Prometheus scraping.
func New(cfg Config) (*Telemetry, error) {
	// Resource
	// Описывает этот экземпляр сервиса.
	// Все spans и метрики помечаются этими атрибутами.
	res, err := resource.New(context.Background(),
		resource.WithAttributes(
			attribute.String("service.name", cfg.ServiceName),
			attribute.String("service.version", cfg.ServiceVersion),
			attribute.String("deployment.environment", cfg.Environment),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create otel resource: %w", err)
	}

	// TracerProvider
	// Управляет трейсами. AlwaysSample = 100% сэмплинг (для dev).
	// В production: sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.1))
	// Без OTLP экспортёра spans остаются локально - добавь при необходимости:
	//   exp, _ := otlptracehttp.New(ctx, otlptracehttp.WithEndpoint("collector:4318"))
	//   sdktrace.WithBatcher(exp)
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tracerProvider)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	// MeterProvider + Prometheus Exporter
	// otelprometheus регистрирует сборщик в prometheus.DefaultRegisterer.
	// При GET /metrics Prometheus читает накопленные значения.
	promExporter, err := otelprometheus.New()
	if err != nil {
		return nil, fmt.Errorf("failed to create prometheus exporter: %w", err)
	}

	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(promExporter),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(meterProvider)

	// Создаём метрики
	meter := meterProvider.Meter(cfg.ServiceName)
	metrics, err := newMetrics(meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create metrics: %w", err)
	}

	// Bind synchronously: an occupied metrics port is a visible startup error.
	listener, err := net.Listen("tcp", cfg.MetricsPort)
	if err != nil {
		_ = meterProvider.Shutdown(context.Background())
		_ = tracerProvider.Shutdown(context.Background())
		return nil, fmt.Errorf("listen for metrics: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(prometheus.DefaultGatherer,
		promhttp.HandlerOpts{EnableOpenMetrics: true}))
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{
		Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second,
	}
	go func() {
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			otel.Handle(err)
		}
	}()

	return &Telemetry{
		TracerProvider: tracerProvider,
		MeterProvider:  meterProvider,
		Metrics:        metrics,
		server:         srv,
	}, nil
}

// newMetrics создаёт все инструменты метрик.
//
// Naming conventions (Prometheus best practices):
//   - snake_case
//   - Единицы в имени: _seconds, _bytes, _total
//   - Счётчики: _total
//   - Гистограммы: _seconds / _bytes
func newMetrics(meter metric.Meter) (*Metrics, error) {
	paymentsCreated, err := meter.Int64Counter(
		"payments_created_total",
		metric.WithDescription("Total number of payment creation requests (unique + duplicates excluded)"),
	)
	if err != nil {
		return nil, fmt.Errorf("payments_created_total: %w", err)
	}

	paymentsProcessed, err := meter.Int64Counter(
		"payments_processed_total",
		metric.WithDescription("Total number of payments successfully processed by the processor"),
	)
	if err != nil {
		return nil, fmt.Errorf("payments_processed_total: %w", err)
	}

	paymentsFailed, err := meter.Int64Counter(
		"payments_failed_total",
		metric.WithDescription("Total number of payments failed (gateway rejection, validation error)"),
	)
	if err != nil {
		return nil, fmt.Errorf("payments_failed_total: %w", err)
	}

	duplicatesBlocked, err := meter.Int64Counter(
		"payments_duplicates_blocked_total",
		metric.WithDescription("Total number of duplicate payment requests blocked by idempotency key. "+
			"Counts rejected duplicate requests; it does not prove end-to-end exactly-once."),
	)
	if err != nil {
		return nil, fmt.Errorf("payments_duplicates_blocked_total: %w", err)
	}

	// Histogram buckets для latency в секундах.
	// Выбраны вокруг реальных ожидаемых значений:
	//   5ms   - очень быстро (только БД)
	//   25ms  - норма (БД + минимальная обработка)
	//   100ms - приемлемо (БД + gateway)
	//   500ms - медленно, нужно расследовать
	//   2s    - критично
	processingDuration, err := meter.Float64Histogram(
		"payment_processing_duration_seconds",
		metric.WithDescription("End-to-end payment processing duration in seconds"),
		metric.WithExplicitBucketBoundaries(0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.0, 5.0),
	)
	if err != nil {
		return nil, fmt.Errorf("payment_processing_duration_seconds: %w", err)
	}

	httpDuration, err := meter.Float64Histogram("http_request_duration_seconds",
		metric.WithDescription("HTTP request duration in seconds"),
		metric.WithExplicitBucketBoundaries(0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1, 2, 5))
	if err != nil {
		return nil, err
	}

	return &Metrics{
		PaymentsCreated:    paymentsCreated,
		PaymentsProcessed:  paymentsProcessed,
		PaymentsFailed:     paymentsFailed,
		DuplicatesBlocked:  duplicatesBlocked,
		ProcessingDuration: processingDuration,
		HTTPDuration:       httpDuration,
	}, nil
}

// Shutdown сбрасывает буферизованные spans и метрики.
// Вызывать в defer в main() перед выходом.
func (t *Telemetry) Shutdown(ctx context.Context) {
	_ = t.server.Shutdown(ctx)
	_ = t.TracerProvider.Shutdown(ctx)
	_ = t.MeterProvider.Shutdown(ctx)
}

// HTTP MIDDLEWARE

// wrappedResponseWriter перехватывает HTTP статус код
// чтобы записать его в span и метрики.
type wrappedResponseWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (w *wrappedResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	if code >= 100 && code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.wroteHeader = true
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *wrappedResponseWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}

// HTTPMiddleware добавляет к каждому HTTP запросу:
//   - OpenTelemetry span с атрибутами запроса/ответа
//   - Запись в histogram http_request_duration_seconds
//
// Использование:
//
//	mux := http.NewServeMux()
//	mux.HandleFunc("POST /payments", handleCreatePayment)
//	handler := telemetry.HTTPMiddleware(tel.Metrics)(mux)
//	http.ListenAndServe(":8080", handler)
func HTTPMiddleware(metrics *Metrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			// Создаём span для этого HTTP запроса.
			// Вложенные spans (handleCreatePayment, postgres query) станут его child spans.
			tracer := otel.Tracer("http-server")
			ctx, span := tracer.Start(otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header)), r.Method,
				trace.WithAttributes(
					attribute.String("http.method", r.Method),
					attribute.String("http.user_agent", r.UserAgent()),
				),
			)
			defer span.End()

			rw := &wrappedResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
			routedRequest := r.WithContext(ctx)
			next.ServeHTTP(rw, routedRequest)
			route := routedRequest.Pattern
			if route == "" {
				route = "unmatched"
			}
			span.SetName(route)
			span.SetAttributes(attribute.String("http.route", route))

			duration := time.Since(start).Seconds()

			span.SetAttributes(
				attribute.Int("http.status_code", rw.statusCode),
				attribute.Float64("http.duration_seconds", duration),
			)

			// Записываем latency с лейблами метода и статуса.
			// В Grafana: histogram_quantile(0.99, rate(payment_processing_duration_seconds_bucket[1m]))
			metrics.HTTPDuration.Record(ctx, duration,
				metric.WithAttributes(
					attribute.String("http.method", r.Method),
					attribute.Int("http.status_code", rw.statusCode),
				),
			)
		})
	}
}

// ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ

// StartSpan создаёт дочерний span.
// Всегда defer span.End() сразу после вызова.
//
// Пример:
//
//	ctx, span := telemetry.StartSpan(ctx, "CreatePayment",
//	    attribute.String("payment.id", id.String()),
//	)
//	defer span.End()
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	tracer := otel.Tracer("payment-system")
	ctx, span := tracer.Start(ctx, name)
	if len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}
	return ctx, span
}
