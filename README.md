# Distributed OCR

![CI](https://github.com/JuanBernal13/kafka-distributed-system-ocr-processing/actions/workflows/ci.yml/badge.svg)

Pipeline asíncrono de OCR para PDFs construido con **Java 21 + Spring Boot 3**, **Apache Kafka**, **PostgreSQL** y **S3** (LocalStack en local).

La API solo acepta el PDF, lo guarda en S3 y encola el trabajo. Un worker **dispatcher** parte el PDF en una tarea por página (`ocr.pages`), y los workers de página extraen el texto de cada página en paralelo y guardan el resultado. Cuando llega la última página, el job pasa a `DONE`. API y workers son el mismo artefacto levantado con configuración distinta.

## Arquitectura

```
              POST /jobs                     GET /jobs/{id}  POST /jobs/{id}/retry
                  │                                  │                 │
                  ▼                                  │                 │
           ┌─────────────┐                           │                 │
           │     API     │──────────┐                │                 │
           └─────────────┘          ▼                ▼                 │
             │        │       ┌──────────┐                           │
             │        │       │ Postgres │◄──────────────────────────┘
             ▼        ▼       └──────────┘
       ┌─────────┐  ocr.jobs        ▲   estado, páginas y resultado
       │   S3    │     │            │
       └─────────┘     ▼            │
             ▲   ┌──────────┐       │
             │   │ Dispatcher│──────┘  (PROCESSING + pageCount)
             │   └──────────┘
             │        │ 1 mensaje por página
             │        ▼
             │    ocr.pages
             │        │
             │        ▼
             │   ┌────────────────────┐
             └───│ Page workers (N)   │──► última página: DONE
                 │ grupo ocr-page-workers
                 └────────────────────┘
                          │ error tras 3 reintentos
                          ▼
                    ocr.jobs.dlq
```

### Flujo de un trabajo

1. `POST /jobs` valida que el archivo sea un PDF (`%PDF-`, máx. 25 MB), crea el job en estado `QUEUED`, guarda el PDF en S3 como `s3://<bucket>/<uuid>.pdf` y publica el `job_id` en `ocr.jobs` (key = `job_id`).
2. El **dispatcher** (grupo `ocr-workers`) lee el PDF, cuenta las páginas, marca el job `PROCESSING` con su `pageCount` y publica una tarea `<jobId>:<pagina>` por página en `ocr.pages`.
3. Los **page workers** (grupo `ocr-page-workers`) consumen las páginas en paralelo. Para cada página:
   - Si tiene capa de texto, usa `PDFTextStripper` (PDFBox). No invoca OCR.
   - Si está vacía (PDF escaneado), la renderiza a 300 DPI y ejecuta Tesseract (`spa+eng`).
   - Guarda la página en `job_pages` (con bloqueo de la fila del job para serializar el cierre).
4. Cuando están todas las páginas, el job pasa a `DONE` y se guarda el resultado JSON en Postgres.
5. Si un mensaje falla, se reintenta con backoff exponencial (1 s, 2 s, 4 s); tras 3 reintentos el job queda `FAILED` y el mensaje se publica en `ocr.jobs.dlq`. Un job `FAILED` se puede reencolar con `POST /jobs/{id}/retry`.

## Stack

| Pieza | Tecnología |
|---|---|
| API / workers | Java 21, Spring Boot 3.4, Spring Web, Spring Data JPA |
| Mensajería | Apache Kafka 3.8 (KRaft, sin ZooKeeper), Spring Kafka |
| Estado de jobs | PostgreSQL 16 |
| Almacenamiento de PDFs | S3 (AWS SDK for Java v2), LocalStack en local |
| PDF / OCR | Apache PDFBox 3.0, Tesseract (binario del sistema) |
| Observabilidad | Spring Boot Actuator, Micrometer + Prometheus, Grafana |
| Infra local | Docker + Docker Compose |

## Estructura

```
src/main/java/com/distributedocr/
├── DistributedOcrApplication.java
├── api/          JobController, JobResponse, DlqController  # endpoints REST
├── config/       KafkaConfig, RetryConfig, S3Config         # topics, reintentos/DLQ y cliente S3
├── dlq/          DlqService, DlqMessage                     # lectura del topic de DLQ
├── job/          Job, JobPage, JobStatus, PageTask, JobRepository, JobPageRepository, JobService, JobsMetrics
├── ocr/          PdfOcrService, OcrResult                    # extracción de texto + fallback Tesseract
├── storage/      S3Storage                                  # PDFs en S3 (LocalStack en local)
└── worker/       JobConsumer (dispatcher), PageConsumer     # @KafkaListener
src/main/resources/application.yml
monitoring/       prometheus.yml + provisioning/dashboard de Grafana
Dockerfile, docker-compose.yml
```

## Cómo ejecutarlo

Requisitos: Docker con Compose. No hace falta Java, Maven ni Tesseract en el host.

```bash
docker compose up --build
```

Esto levanta Kafka, Postgres, LocalStack (S3 en `http://localhost:4566`), la API en `http://localhost:8080`, un worker, Prometheus en `http://localhost:9090` y Grafana en `http://localhost:3000` (`admin` / `admin`, dashboard **Distributed OCR** ya provisionado). La primera vez tarda unos minutos (compila el proyecto y descarga dependencias).

El bucket `ocr-pdfs` se crea automáticamente al arrancar la API o el worker. Para inspeccionar los PDFs almacenados:

```bash
docker compose exec localstack awslocal s3 ls s3://ocr-pdfs
```

Para escalar workers:

```bash
docker compose up -d --scale worker=3
```

Para bajar todo (conserva los volúmenes) y borrar datos:

```bash
docker compose down
docker compose down -v
```

## Tests

| Comando | Qué ejecuta | Necesita infraestructura |
|---|---|---|
| `mvn test` | Tests unitarios (`*Test`): `JobServiceTest` con Mockito, `PageTaskTest` y `PdfOcrServiceTest` con PDFs generados con PDFBox | No |
| `mvn verify` | Tests unitarios + integración (`*IT`): `OcrFlowIT` sube un PDF por HTTP, espera al worker y consulta el resultado | Sí: Postgres y Kafka en `localhost` (5432, 9092). S3 se reemplaza por un mock en memoria, así que no hace falta LocalStack |

El workflow [`.github/workflows/ci.yml`](.github/workflows/ci.yml) corre `mvn -B verify` en cada push usando contenedores de servicio de GitHub Actions para Postgres y Kafka. No hace falta configurar nada más ni tener credenciales de LocalStack.

## API

### Enviar un PDF

```bash
curl -F "file=@documento.pdf" http://localhost:8080/jobs
```

Respuesta `202 Accepted`:

```json
{
  "id": "0d5c1f9e-6e5b-4d0e-9a4e-0b6f6d1c2a11",
  "filename": "documento.pdf",
  "status": "QUEUED",
  "pageCount": 0,
  "error": null,
  "createdAt": "2026-01-15T10:00:00Z",
  "updatedAt": "2026-01-15T10:00:00Z"
}
```

### Consultar estado

```bash
curl http://localhost:8080/jobs/<id>
```

Estados posibles: `QUEUED`, `PROCESSING`, `DONE`, `FAILED` (con el campo `error`).

### Obtener resultado

```bash
curl http://localhost:8080/jobs/<id>/result
```

Devuelve `200` solo cuando el job está `DONE`; si no, `409 Conflict`.

```json
{
  "jobId": "0d5c1f9e-6e5b-4d0e-9a4e-0b6f6d1c2a11",
  "pages": [
    { "page": 1, "ocr": false, "text": "Texto de la página 1" },
    { "page": 2, "ocr": true, "text": "Texto reconocido por Tesseract" }
  ]
}
```

### Reintentar un job fallido (DLQ)

```bash
curl -X POST http://localhost:8080/jobs/<id>/retry
```

Solo aplica a jobs `FAILED` (si no, `409 Conflict`). Borra las páginas parciales, devuelve el job a `QUEUED` y lo publica de nuevo en `ocr.jobs`; responde `202` con el job.

### Ver mensajes en la DLQ

```bash
curl http://localhost:8080/dlq
```

Lista los mensajes del topic `ocr.jobs.dlq` (`partition`, `offset`, `key`, `value`). El `value` es el `job_id` (fallo del dispatcher) o `<jobId>:<pagina>` (fallo de una página); en ambos casos el job asociado queda `FAILED` y se reintenta con `POST /jobs/{jobId}/retry`.

### Errores

| Código | Cuándo |
|---|---|
| `400` | El archivo no es un PDF |
| `404` | Job inexistente |
| `409` | Resultado solicitado antes de terminar, o retry de un job que no está `FAILED` |
| `503` | S3 o Kafka no disponibles al encolar (el job queda `FAILED`) |

## Observabilidad

| Herramienta | URL | Qué ofrece |
|---|---|---|
| Actuator | `http://localhost:8080/actuator` | `health` (con probes `liveness`/`readiness`), `info`, `metrics`, `prometheus` |
| Prometheus | `http://localhost:9090` | Scrapea `/actuator/prometheus` de la API cada 5 s |
| Grafana | `http://localhost:3000` | Dashboard **Distributed OCR**: jobs por estado (`ocr_jobs{status}`), requests HTTP/s, latencia p95, heap JVM y CPU |

`ocr_jobs{status="QUEUED|PROCESSING|DONE|FAILED"}` es una métrica propia (`JobsMetrics`, gauge sobre la tabla `jobs`); el resto son métricas automáticas de Spring Boot/Micrometer (HTTP, JVM, proceso).

## Kafka

| Topic | Particiones | Uso |
|---|---|---|
| `ocr.jobs` | 6 | Trabajos a partir. Key = `job_id`, value = `job_id` |
| `ocr.pages` | 6 | Una tarea por página. Key = `job_id`, value = `<jobId>:<pagina>` |
| `ocr.jobs.dlq` | 1 | Mensajes de `ocr.jobs` u `ocr.pages` que agotaron los reintentos |

- **Consumer groups:** `ocr-workers` (dispatcher: reparte páginas, hasta 6 activos) y `ocr-page-workers` (procesa páginas, hasta 6 activos con 6 particiones). En ambos, cada partición la consume un worker a la vez.
- **Key = `job_id`:** todos los mensajes de un mismo job caen en la misma partición, en orden.
- **Entrega:** at-least-once. El commit del offset es manual por registro (`ack-mode: record`) después de procesar. Los consumers son idempotentes: un job `DONE` se ignora y una página repetida se sobrescribe.
- **Cierre del job:** el `UPDATE` de la última página bloquea la fila del job (`SELECT ... FOR UPDATE`) para que dos páginas terminando a la vez no se pisen; la que ve todas las páginas guarda el resultado y marca `DONE`.
- **Reintentos:** `DefaultErrorHandler` con `ExponentialBackOffWithMaxRetries(3)` dentro de cada worker. No se crean topics de retry con delay porque Kafka no los trae nativamente y para este volumen es complejidad innecesaria.
- **DLQ:** al agotar reintentos, `RetryConfig` marca el job como `FAILED` con el error y publica el mensaje en `ocr.jobs.dlq`. El job se reintenta con `POST /jobs/{id}/retry`.

## Configuración

Variables de entorno (con su valor por defecto en `application.yml`):

| Variable | Default | Descripción |
|---|---|---|
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/ocr` | Conexión a Postgres |
| `SPRING_DATASOURCE_USERNAME` | `ocr` | Usuario de base de datos |
| `SPRING_DATASOURCE_PASSWORD` | `ocr` | Password de base de datos |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Brokers de Kafka |
| `S3_ENDPOINT` | `http://localhost:4566` | Endpoint de S3 (LocalStack en local) |
| `S3_REGION` | `us-east-1` | Región de S3 |
| `S3_BUCKET` | `ocr-pdfs` | Bucket donde se guardan los PDFs |
| `S3_ACCESS_KEY` | `test` | Access key de S3 |
| `S3_SECRET_KEY` | `test` | Secret key de S3 |
| `TESSERACT_CMD` | `tesseract` | Ruta del binario de Tesseract |
| `TESSERACT_LANG` | `spa+eng` | Idiomas de OCR (`-l`) |
| `WORKER_ENABLED` | `true` | Si `false`, la instancia no consume trabajos (modo API) |
| `WORKER_GROUP` | `ocr-workers` | Consumer group del dispatcher |
| `PAGE_WORKER_GROUP` | `ocr-page-workers` | Consumer group de los page workers |

En `docker-compose.yml`, `api` corre con `WORKER_ENABLED=false` y `worker` con `WORKER_ENABLED=true`.
