# Monitoring from a Developer Perspective and Validating Performance

Observability and performance validation are cornerstones for ensuring that modern applications function reliably, scalably, and efficiently. From a developer's perspective, monitoring means not only collecting metrics but also interpreting signals that reveal the application's internal behavior.

### Key aspects of observability

- Logs

   - Capture detailed application events.

   - Useful for debugging, error tracking, and auditing.

   - Best practices: standardize format, include context (request ID, user, service).

- Metrics

   - Numerical indicators about the application's status.

   - Examples: latency, throughput, CPU/memory usage, errors per second.

   - Common tools: Prometheus, Grafana.

- Traces (Distributed Tracing)

   - Allow you to follow the path of a request through multiple services.

   - Useful for identifying bottlenecks in distributed architectures.

   - Tools: OpenTelemetry, Jaeger, Zipkin.

### Validação de performance

- Testes de carga (Load Testing)

   - Avaliam como a aplicação se comporta sob diferentes níveis de tráfego.

   - Ferramentas: JMeter, Locust, k6.

- Testes de estresse (Stress Testing)

   - Identificam o ponto de falha da aplicação quando submetida a tráfego extremo.

- Testes de endurance (Soak Testing)

   - Validam estabilidade da aplicação sob carga contínua por longos períodos.

- Benchmarks

   - Comparação de performance entre versões ou configurações diferentes da aplicação.




