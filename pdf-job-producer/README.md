
# PDF Job Producer

## 1. Overview

A Java-based PDF job producer that retrieves pending PDF jobs from PostgreSQL through PgBouncer and publishes them to Redis Streams.

The application uses the PostgreSQL transactional outbox pattern to track job publication and support reliable retry handling.

## 2. Architecture

PostgreSQL (pdf_jobs + pdf_job_outbox)
             |
             v
        PgBouncer
          (TLS)
             |
             v
      Java PDF Producer
             |
             v
       Redis Streams
        app:pdf:jobs

## 3. Technology Stack

- Java 25
- Maven 3.9.12
- PostgreSQL 18
- PgBouncer 1.25.1
- Redis 8.0.5
- Jedis 6.2.0
- PostgreSQL JDBC 42.7.8
- Linux / Ubuntu EC2

## 4. Project Structure

task128/
├── src/main/java/com/pdf/producer/
│   ├── PdfJobProducer.java
│   └── DatabaseConnectionTest.java
├── config/
│   └── producer.properties
├── certs/
│   ├── ca.crt
│   ├── client.crt
│   └── client-jdbc.der
├── logs/
├── target/
├── pom.xml
├── Makefile
├── .gitignore
└── README.md

Sensitive configuration and certificates are excluded from Git.

## 5. Database Design

### pdf_jobs

Stores PDF generation job information.

Important fields:

- job_id
- report_id
- status
- attempts
- max_attempts
- file_path
- error_message
- created_at
- updated_at

### pdf_job_outbox

Tracks Redis publication.

Important fields:

- job_id
- status
- redis_stream_id
- attempts
- last_error
- created_at
- published_at

Outbox statuses:

- pending
- published

## 6. Redis Configuration

Redis Stream:

app:pdf:jobs

Producer ACL user:

pdfproducer

Required permissions:

- PING
- XADD
- XLEN
- XRANGE

Redis persistence:

appendonly yes
appendfsync everysec

Redis data directory:

/var/lib/redis

## 7. PostgreSQL Connectivity

The producer connects through PgBouncer using JDBC TLS.

Connection endpoint:

172.31.3.81:6432

Database:

appdb

Authentication:

SCRAM-SHA-256

TLS mode:

verify-ca

Client certificates are stored in the protected certs directory.

## 8. Producer Workflow

1. Load producer.properties.
2. Connect to PostgreSQL through PgBouncer.
3. Authenticate to Redis.
4. Select pending outbox records.
5. Lock records using FOR UPDATE SKIP LOCKED.
6. Publish job information using Redis XADD.
7. Update pdf_jobs status to queued.
8. Update pdf_job_outbox status to published.
9. Commit the PostgreSQL transaction.
10. Record publication errors and retry eligible jobs.

The producer processes configurable batches and waits for the configured polling interval after every processing cycle. The default interval is 5000 milliseconds (5 seconds), regardless of whether jobs were published or the queue was empty.

## 9. Configuration

File:

config/producer.properties

Important settings:

producer.batch.size=10
producer.poll.interval.ms=5000

Database and Redis credentials are stored in this protected file and must not be committed to Git.

## 10. Build

Build the project and copy runtime dependencies:

make build

Compile:

make compile

Run Maven tests:

make test

Package:

make package

## 11. Run the Producer

Continuous mode:

make run

One-time mode:

java -cp "target/classes:target/dependency/*" \
com.pdf.producer.PdfJobProducer --once

Stop continuous mode with Ctrl+C.

## 12. Verification Commands

Check Redis Stream length:

redis-cli --user pdfproducer --askpass \
XLEN app:pdf:jobs

Read Redis Stream messages:

redis-cli --user pdfproducer --askpass \
XRANGE app:pdf:jobs - +

Check PostgreSQL outbox:

SELECT status, COUNT(*)
FROM pdf_job_outbox
GROUP BY status;

Check Redis service:

sudo systemctl status redis-server

## 13. Validation Results

- Maven build completed successfully.
- PostgreSQL JDBC TLS connection validated.
- Redis ACL authentication validated.
- Single-job publication validated.
- Batch publication validated.
- Initial 99 outbox jobs published successfully.
- Additional Task 130 test job (job_id 205) published successfully.
- Redis Stream message verified with job_id, report_id and event_type.
- PostgreSQL outbox status verified as published.
- Empty queue handling validated.
- Five-second polling after every processing cycle validated.
- Continuous polling tested across multiple cycles.
- JVM shutdown hook validated.
- Redis AOF configuration and files verified.

## 14. Reliability Considerations

PostgreSQL and Redis do not share an atomic transaction.

If Redis accepts a message but PostgreSQL fails to commit, a duplicate message may be published during retry.

Consumers should use job_id for idempotency and duplicate protection.

Jobs reaching the configured retry limit require monitoring and manual investigation.

## 15. Security

- Dedicated Redis ACL user for the producer.
- PostgreSQL access restricted to required tables and columns.
- PgBouncer TLS connection.
- Private key permissions restricted.
- Configuration file permissions restricted.
- Credentials and certificates excluded from Git.
