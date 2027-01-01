package usageconsumer

import (
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// attrOffset is the record's offset in its partition (messaging.kafka.offset
// is not yet in the stable conventions).
const attrOffset = attribute.Key("messaging.kafka.offset")

// processAttributes describe the processing of record.
func processAttributes(record *kgo.Record) trace.SpanStartOption {
	return trace.WithAttributes(
		semconv.MessagingSystemNameKafka, semconv.MessagingOperationTypeProcess,
		semconv.MessagingDestinationName(record.Topic),
		semconv.MessagingDestinationPartitionID(strconv.Itoa(int(record.Partition))),
		attrOffset.Int64(record.Offset),
	)
}

// orNoTracer is tracer, or one that traces nothing.
func orNoTracer(tracer trace.Tracer) trace.Tracer {
	if tracer == nil {
		return noop.NewTracerProvider().Tracer("")
	}
	return tracer
}

// orNoPropagator is propagator, or one that carries nothing.
func orNoPropagator(propagator propagation.TextMapPropagator) propagation.TextMapPropagator {
	if propagator == nil {
		return propagation.NewCompositeTextMapPropagator()
	}
	return propagator
}
