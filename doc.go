// Package samsara supervises the lifecycle of a Go service's components:
// ordered startup, readiness, health checks, restarts and graceful shutdown.
//
// Everything a service depends on (a database pool, a cache, a queue consumer,
// an HTTP server) is a [Component]. A [Supervisor] starts components in
// registration order, waits for each to call ready(), polls those that
// implement [HealthChecker], restarts them according to their [RestartPolicy],
// and stops them in reverse order on shutdown. A component's [Tier] decides
// what its failure does to the rest of the service: shut it down, mark it not
// ready, or only log.
//
// [HealthServer] exposes /livez, /readyz and /healthz for Kubernetes probes
// and Docker HEALTHCHECK. [Application] ties a Supervisor and an optional main
// function to OS signals.
//
// The package uses only the standard library. Ready-made components for
// PostgreSQL, SQLite, Redis, RabbitMQ, S3, gRPC, Fiber and Prometheus are
// separate modules in the github.com/sunkek/samsara-components repository.
package samsara
