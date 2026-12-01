# NEXUS REST API

## Base URL

Local Docker Compose deployment:

http://localhost:8080

Interactive OpenAPI documentation:

http://localhost:8080/docs

## Endpoint reference

| Method | Endpoint | Purpose |
|---|---|---|
| POST | /api/v1/jobs | Submit a job |
| GET | /api/v1/jobs/{job_id} | Retrieve job status and result |
| GET | /api/v1/jobs | List jobs with pagination |
| GET | /health | Application liveness |
| GET | /ready | Application readiness |
| GET | /metrics | Prometheus metrics |

## Submit a job

POST /api/v1/jobs

Request:

```json
{
  "task_type": "sha256",
  "input_text": "hello"
}
```

The API accepts UTF-8 text containing 1 to 65,536 characters.
Null characters and additional request fields are rejected.

The currently implemented task type is sha256.

Successful submission returns HTTP 201 and a job representation
with the following fields:

| Field | Type |
|---|---|
| id | UUID |
| task_type | String |
| status | String |
| created_at | Timestamp |
| updated_at | Timestamp |
| result | String or null |
| error | String or null |

Submission is asynchronous. HTTP 201 confirms that the job
has been accepted, not that computation has completed.

## Retrieve a job

GET /api/v1/jobs/{job_id}

Returns HTTP 200 with the current job representation.

Supported statuses:

- pending
- running
- succeeded
- failed

Unknown job identifiers return HTTP 404.
Invalid UUID values return HTTP 422.

## List jobs

GET /api/v1/jobs?limit=20&offset=0

Pagination parameters:

| Parameter | Default | Constraint |
|---|---|---|
| limit | 50 | Between 1 and 100 |
| offset | 0 | Non-negative integer |

The response is an array of job representations.

## Command-line example

Submit a job:

```bash
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"task_type":"sha256","input_text":"hello"}'
```

Retrieve a job using the returned UUID:

```bash
curl -sS http://localhost:8080/api/v1/jobs/JOB_UUID
```

The expected SHA-256 result for hello is:

```text
2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824
```

List recent jobs:

```bash
curl -sS 'http://localhost:8080/api/v1/jobs?limit=10&offset=0'
```

## Health and observability

GET /health returns application liveness.

GET /ready checks PostgreSQL connectivity in the deployed
database-backed application. Database unavailability returns
HTTP 503.

GET /metrics exposes Prometheus-compatible process and HTTP
metrics.

## API limitations

Execution history is stored in DynamoDB through the audit
publication pipeline. The current REST API does not expose a
dedicated execution-history endpoint.

The local API does not implement authentication, authorization,
request idempotency keys or production rate limiting.

Keep the development deployment on trusted local interfaces.
