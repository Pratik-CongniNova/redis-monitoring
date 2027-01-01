package com.pdf.worker;

import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.resps.StreamEntry;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class PdfJobWorker {

    private static final Set<String> inFlight =
            ConcurrentHashMap.newKeySet();

    private static final Set<String> completedJobs =
            ConcurrentHashMap.newKeySet();

    private static final Map<String, Long> retryAfter =
            new ConcurrentHashMap<>();

private static final AtomicBoolean running =
        new AtomicBoolean(true);

    public static void main(String[] args) throws Exception {

        Properties p = new Properties();

        try (var input = Files.newInputStream(
                Path.of("config/worker.properties"))) {
            p.load(input);
        }

        String jdbcUrl = p.getProperty("postgres.url")
                + "?sslmode=" + p.getProperty("postgres.sslmode")
                + "&sslrootcert=" + p.getProperty("postgres.sslrootcert")
                + "&sslcert=" + p.getProperty("postgres.sslcert")
                + "&sslkey=" + p.getProperty("postgres.sslkey");

        String stream = p.getProperty("redis.stream");

        int port = Integer.parseInt(
                p.getProperty("redis.port", "6379"));

        int poll = Integer.parseInt(
                p.getProperty("worker.poll.interval.ms", "1000"));

        int concurrency = Integer.parseInt(
                p.getProperty("worker.concurrency", "3"));

        Path output = Path.of(
                p.getProperty("worker.output.dir"));

        Files.createDirectories(output);

        Set<String> allowedJobs = new HashSet<>();

        String jobIds = p.getProperty("worker.job.ids", "");

        if (!jobIds.isBlank()) {
            for (String id : jobIds.split(",")) {
                if (!id.isBlank()) {
                    allowedJobs.add(id.trim());
                }
            }
        } else {
            String singleJob = p.getProperty("worker.job.id", "");

            if (!singleJob.isBlank()) {
                allowedJobs.add(singleJob.trim());
            }
        }

        ExecutorService workers =
                Executors.newFixedThreadPool(concurrency);

Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    System.out.println("Shutdown signal received...");
    running.set(false);

    System.out.println("Stopping PDF workers...");
    workers.shutdown();

    try {
        if (!workers.awaitTermination(30, TimeUnit.SECONDS)) {
            System.out.println("Forcing worker shutdown...");
            workers.shutdownNow();
        }
    } catch (InterruptedException e) {
        workers.shutdownNow();
        Thread.currentThread().interrupt();
    }

    System.out.println("PDF Worker stopped");
}, "pdf-worker-shutdown"));


        System.out.println("PDF Worker started");
        System.out.println("Redis stream: " + stream);
        System.out.println("Output directory: " + output);
        System.out.println("Concurrency: " + concurrency);

        if (!allowedJobs.isEmpty()) {
            System.out.println("Restricted job IDs: " + allowedJobs);
        } else {
            System.out.println("Job filter: DISABLED");
        }

        var redisConfig = redis.clients.jedis.DefaultJedisClientConfig.builder()
                .user(p.getProperty("redis.username"))
                .password(p.getProperty("redis.password"))
                .build();

        // Remains false until the first successful PING.
        // Subsequent successful PINGs are reported as reconnections.
        boolean hasConnectedSuccessfully = false;

        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {

                try (JedisPooled redis = new JedisPooled(
                        new redis.clients.jedis.HostAndPort(
                                p.getProperty("redis.host"), port),
                        redisConfig)) {

                    // A new pool is created on every outer-loop attempt.
                    String pingResponse = redis.ping();
                    if (!"PONG".equalsIgnoreCase(pingResponse)) {
                        throw new IllegalStateException(
                                "Unexpected Redis PING response: " + pingResponse);
                    }

                    if (hasConnectedSuccessfully) {
                        System.out.println("Redis reconnection successful.");
                    } else {
                        System.out.println("Redis connection established successfully.");
                        hasConnectedSuccessfully = true;
                    }

                    while (running.get() && !Thread.currentThread().isInterrupted()) {

                        List<StreamEntry> entries =
                                redis.xrange(stream, "-", "+");

                        for (StreamEntry entry : entries) {

                            Map<String, String> fields = entry.getFields();
                            String id = fields.get("job_id");

                            if (id == null) {
                                continue;
                            }

                            if (!allowedJobs.isEmpty() && !allowedJobs.contains(id)) {
                                continue;
                            }

                            if (completedJobs.contains(id)) {
                                continue;
                            }

                            Long nextTime = retryAfter.get(id);
                            if (nextTime != null
                                    && System.currentTimeMillis() < nextTime) {
                                continue;
                            }

                            if (!inFlight.add(id)) {
                                continue;
                            }

                            try {
                                long jobId = Long.parseLong(id);

                                workers.submit(() -> {
                                    try {
                                        JobResult result =
                                                processJob(jdbcUrl, p, jobId, output);

                                        if (result.terminal) {
                                            completedJobs.add(id);
                                            retryAfter.remove(id);
                                        } else if (result.retryAt > 0) {
                                            retryAfter.put(id, result.retryAt);
                                        }

                                    } catch (Exception e) {
                                        System.err.println(
                                                "Job " + id + " error: " + e.getMessage());
                                        retryAfter.put(
                                                id,
                                                System.currentTimeMillis() + 5000);
                                    } finally {
                                        inFlight.remove(id);
                                    }
                                });

                            } catch (RuntimeException e) {
                                inFlight.remove(id);
                                throw e;
                            }
                        }

                        Thread.sleep(poll);
                    }

                } catch (RuntimeException e) {

                    if (!running.get()) {
                        break;
                    }

                    System.err.println(
                            "Redis connection failed at "
                                    + LocalDateTime.now() + ": " + e.getMessage());
                    System.err.println(
                            "Retrying Redis connection in 5 seconds...");

                    try {
                        Thread.sleep(5000);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }

        } finally {

            System.out.println("Stopping PDF workers...");
            workers.shutdown();

            if (!workers.awaitTermination(30, TimeUnit.SECONDS)) {
                System.out.println("Forcing worker shutdown...");
                workers.shutdownNow();
            }

            System.out.println("PDF Worker stopped");
        }
    }

    private static JobResult processJob(
            String jdbcUrl,
            Properties p,
            long jobId,
            Path output) throws Exception {

        try (Connection db = DriverManager.getConnection(
                jdbcUrl,
                p.getProperty("postgres.username"),
                p.getProperty("postgres.password"))) {

            db.setAutoCommit(false);

            long reportId;
            int attempts;
            int maxAttempts;
            String status;
            String reportName;
            String reportType;
            String reportData;
            Timestamp nextRetry;
            Timestamp processingSince;

            String sql = """
                    SELECT j.report_id,
                           j.status,
                           j.attempts,
                           j.max_attempts,
                           j.next_retry_at,
COALESCE(j.started_at, j.updated_at, j.created_at)
           AS processing_since,
                           r.report_name,
                           r.report_type,
                           r.report_data::text
                    FROM pdf_jobs j
                    LEFT JOIN reports r
                        ON j.report_id = r.report_id
                    WHERE j.job_id = ?
                    FOR UPDATE OF j
                    """;

            try (PreparedStatement ps = db.prepareStatement(sql)) {

                ps.setLong(1, jobId);

                try (ResultSet rs = ps.executeQuery()) {

                    if (!rs.next()) {
                        db.rollback();
                        System.err.println(
                                "Job " + jobId + " not found");
                        return JobResult.terminal();
                    }

                    reportId = rs.getLong("report_id");
                    status = rs.getString("status");
                    attempts = rs.getInt("attempts");
                    maxAttempts = rs.getInt("max_attempts");
                    nextRetry = rs.getTimestamp("next_retry_at");
                    reportName = rs.getString("report_name");
                    reportType = rs.getString("report_type");
                    reportData = rs.getString("report_data");
                    processingSince = rs.getTimestamp("processing_since");
                }
            }

            if (maxAttempts <= 0) {
                maxAttempts = 3;
            }

            if ("completed".equals(status)) {
                db.rollback();
                return JobResult.terminal();
            }

           if ("processing".equals(status)) {

    long timeout = Long.parseLong(
            p.getProperty(
                    "worker.processing.timeout.ms",
                    "60000"));

    long processingTime = processingSince != null
            ? processingSince.getTime()
            : System.currentTimeMillis();

    long age = System.currentTimeMillis() - processingTime;

    if (age < timeout || attempts <= 0) {
        db.rollback();

        return JobResult.retry(
                processingTime + timeout);
    }

    String error =
            "Worker interrupted: processing timeout exceeded";

    Timestamp nextRetryTime = attempts < maxAttempts
            ? new Timestamp(
                    System.currentTimeMillis() + retryDelay(attempts))
            : null;

    try (PreparedStatement update = db.prepareStatement("""
            UPDATE pdf_jobs
            SET status = 'failed',
                error_message = ?,
                next_retry_at = ?
            WHERE job_id = ?
            """)) {

        update.setString(1, error);
        update.setTimestamp(2, nextRetryTime);
        update.setLong(3, jobId);
        update.executeUpdate();
    }

    db.commit();

    System.err.println(
            "Recovered stale job " + jobId
                    + " | Attempts: " + attempts);

    if (attempts >= maxAttempts) {
        return JobResult.terminal();
    }

    return JobResult.retry(nextRetryTime.getTime());
}

            if ("failed".equals(status)) {

                if (attempts >= maxAttempts) {
                    db.rollback();
                    return JobResult.terminal();
                }

                if (nextRetry != null
                        && nextRetry.getTime() > System.currentTimeMillis()) {

                    long retryTime = nextRetry.getTime();
                    db.rollback();

                    return JobResult.retry(retryTime);
                }

                try (PreparedStatement ps = db.prepareStatement(
                        "UPDATE pdf_jobs SET status = 'queued' WHERE job_id = ?")) {
                    ps.setLong(1, jobId);
                    ps.executeUpdate();
                }

                status = "queued";
            }

            if (!"queued".equals(status)) {
                db.rollback();
                return JobResult.terminal();
            }

            try (PreparedStatement ps = db.prepareStatement("""
                    UPDATE pdf_jobs
                    SET status = 'processing',
                        attempts = attempts + 1,
                        started_at = CURRENT_TIMESTAMP,
                        next_retry_at = NULL
                    WHERE job_id = ?
                    """)) {

                ps.setLong(1, jobId);
                ps.executeUpdate();
            }

            attempts++;
            db.commit();

            System.out.println(
                    "Processing job " + jobId
                            + " | Attempt " + attempts);

            if (reportName == null || reportData == null) {

                String error =
                        "Report record missing for report ID " + reportId;

                markFailed(db, jobId, error, attempts, maxAttempts);

                System.err.println(error);

                if (attempts >= maxAttempts) {
                    return JobResult.terminal();
                }

                return JobResult.retry(
                        System.currentTimeMillis()
                                + retryDelay(attempts));
            }

            try {

                LocalDateTime generatedAt = LocalDateTime.now();
                LocalDate today = generatedAt.toLocalDate();

                Path dateFolder = output
                        .resolve(String.valueOf(today.getYear()))
                        .resolve(String.format(
                                "%02d", today.getMonthValue()))
                        .resolve(String.format(
                                "%02d", today.getDayOfMonth()));

                Files.createDirectories(dateFolder);

                String filename = "report-" + reportId
                        + "-job-" + jobId + ".pdf";

                Path finalPath = dateFolder.resolve(filename);

                createPdf(
                        finalPath,
                        reportId,
                        jobId,
                        reportName,
                        reportType,
                        reportData);

                try (PreparedStatement ps = db.prepareStatement("""
                        UPDATE pdf_jobs
                        SET status = 'completed',
                            file_path = ?,
                            completed_at = CURRENT_TIMESTAMP,
                            error_message = NULL,
                            next_retry_at = NULL
                        WHERE job_id = ?
                        """)) {

                    ps.setString(1, finalPath.toString());
                    ps.setLong(2, jobId);
                    ps.executeUpdate();
                }

                db.commit();

                System.out.println(
                        "Job " + jobId + " completed: " + finalPath);

                return JobResult.terminal();

            } catch (Exception e) {

                db.rollback();

                String error = e.getMessage();

                if (error == null) {
                    error = e.getClass().getSimpleName();
                }

                markFailed(db, jobId, error, attempts, maxAttempts);

                System.err.println(
                        "Job " + jobId + " failed: " + error);

                if (attempts >= maxAttempts) {
                    return JobResult.terminal();
                }

                return JobResult.retry(
                        System.currentTimeMillis()
                                + retryDelay(attempts));
            }
        }
    }

    private static void markFailed(
            Connection db,
            long jobId,
            String error,
            int attempts,
            int maxAttempts) throws Exception {

        Timestamp nextRetry = attempts < maxAttempts
                ? new Timestamp(
                        System.currentTimeMillis() + retryDelay(attempts))
                : null;

        try (PreparedStatement ps = db.prepareStatement("""
                UPDATE pdf_jobs
                SET status = 'failed',
                    error_message = ?,
                    next_retry_at = ?
                WHERE job_id = ?
                """)) {

            ps.setString(1, error);
            ps.setTimestamp(2, nextRetry);
            ps.setLong(3, jobId);
            ps.executeUpdate();
        }

        db.commit();
    }

    private static long retryDelay(int attempts) {
        int exponent = Math.min(Math.max(attempts - 1, 0), 5);
        return 5000L * (1L << exponent);
    }

    private static void createPdf(
            Path finalPath,
            long reportId,
            long jobId,
            String reportName,
            String reportType,
            String reportData) throws Exception {

        String timestamp = LocalDateTime.now()
                .format(DateTimeFormatter.ofPattern(
                        "dd MMM yyyy HH:mm:ss"));

        StringBuilder content = new StringBuilder();

        // Header
        content.append("0.12 0.20 0.35 rg\n")
                .append("0 750 595 92 re f\n");

        addPdfText(content, 50, 805, 22, "F2",
                "PDF REPORT", "1 1 1");

        addPdfText(content, 50, 780, 10, "F1",
                "GENERATED REPORT DOCUMENT", "0.85 0.89 0.95");

        // Report information
        addPdfText(content, 50, 720, 13, "F2",
                "REPORT INFORMATION", "0.12 0.20 0.35");

        content.append("0.80 0.83 0.87 RG\n")
                .append("50 708 m 545 708 l S\n");

        String[][] details = {
                {"Report ID", String.valueOf(reportId)},
                {"Job ID", String.valueOf(jobId)},
                {"Report Name", reportName},
                {"Report Type", reportType},
                {"Generated At", timestamp}
        };

        int y = 680;

        for (String[] detail : details) {

            addPdfText(content, 55, y, 10, "F2",
                    detail[0] + ":", "0.25 0.30 0.38");

            addPdfText(content, 190, y, 10, "F1",
                    detail[1], "0.10 0.12 0.16");

            y -= 28;
        }

        // Report data section
        addPdfText(content, 50, 520, 13, "F2",
                "REPORT DATA", "0.12 0.20 0.35");

        content.append("0.80 0.83 0.87 RG\n")
                .append("50 508 m 545 508 l S\n");

        content.append("0.95 0.96 0.98 rg\n")
                .append("50 160 495 330 re f\n");

        String cleanData = reportData.replace("\r", "");
        String[] dataLines = cleanData.split("\n");

        int dataY = 465;
        int maxLength = 85;
        int displayedLines = 0;

        for (String line : dataLines) {

            if (line.isEmpty()) {
                dataY -= 12;
                continue;
            }

            for (int i = 0; i < line.length(); i += maxLength) {

                if (displayedLines >= 22) {
                    break;
                }

                String part = line.substring(
                        i,
                        Math.min(i + maxLength, line.length()));

                addPdfText(content, 65, dataY, 9, "F1",
                        part, "0.15 0.18 0.22");

                dataY -= 14;
                displayedLines++;
            }

            if (displayedLines >= 22) {
                break;
            }
        }

        if (displayedLines >= 22) {
            addPdfText(content, 65, dataY, 9, "F2",
                    "... additional data omitted",
                    "0.50 0.20 0.20");
        }

        // Footer
        content.append("0.80 0.83 0.87 RG\n")
                .append("50 115 m 545 115 l S\n");

        addPdfText(content, 50, 95, 9, "F1",
                "End of Report | Generated by PDF Job Worker",
                "0.40 0.43 0.48");

        addPdfText(content, 50, 75, 8, "F1",
                "Report ID: " + reportId + " | Job ID: " + jobId,
                "0.50 0.53 0.58");

        byte[] streamBytes = content.toString()
                .getBytes(StandardCharsets.ISO_8859_1);

        // PDF objects
        List<byte[]> objects = new ArrayList<>();

        objects.add("<< /Type /Catalog /Pages 2 0 R >>"
                .getBytes(StandardCharsets.ISO_8859_1));

        objects.add("<< /Type /Pages /Kids [3 0 R] /Count 1 >>"
                .getBytes(StandardCharsets.ISO_8859_1));

        objects.add("""
                << /Type /Page /Parent 2 0 R
                /MediaBox [0 0 595 842]
                /Resources << /Font << /F1 4 0 R /F2 5 0 R >> >>
                /Contents 6 0 R >>
                """.getBytes(StandardCharsets.ISO_8859_1));

        objects.add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"
                .getBytes(StandardCharsets.ISO_8859_1));

        objects.add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>"
                .getBytes(StandardCharsets.ISO_8859_1));

        ByteArrayOutputStream streamObject =
                new ByteArrayOutputStream();

        streamObject.write(
                ("<< /Length " + streamBytes.length + " >>\nstream\n")
                        .getBytes(StandardCharsets.ISO_8859_1));

        streamObject.write(streamBytes);

        streamObject.write("\nendstream"
                .getBytes(StandardCharsets.ISO_8859_1));

        objects.add(streamObject.toByteArray());

        // Build PDF file
        ByteArrayOutputStream pdf = new ByteArrayOutputStream();

        pdf.write("%PDF-1.4\n"
                .getBytes(StandardCharsets.ISO_8859_1));

        List<Integer> offsets = new ArrayList<>();

        for (int i = 0; i < objects.size(); i++) {

            offsets.add(pdf.size());

            pdf.write(((i + 1) + " 0 obj\n")
                    .getBytes(StandardCharsets.ISO_8859_1));

            pdf.write(objects.get(i));

            pdf.write("\nendobj\n"
                    .getBytes(StandardCharsets.ISO_8859_1));
        }

        int xrefPosition = pdf.size();

        pdf.write(("xref\n0 " + (objects.size() + 1) + "\n")
                .getBytes(StandardCharsets.ISO_8859_1));

        pdf.write("0000000000 65535 f \n"
                .getBytes(StandardCharsets.ISO_8859_1));

        for (int offset : offsets) {
            pdf.write(String.format("%010d 00000 n \n", offset)
                    .getBytes(StandardCharsets.ISO_8859_1));
        }

        pdf.write(("trailer\n<< /Size " + (objects.size() + 1)
                + " /Root 1 0 R >>\nstartxref\n"
                + xrefPosition + "\n%%EOF")
                .getBytes(StandardCharsets.ISO_8859_1));

        // Atomic file writing
        Path tempPath = finalPath.resolveSibling(
                finalPath.getFileName() + ".tmp");

        try {

            Files.write(tempPath, pdf.toByteArray());

            try {
                Files.move(
                        tempPath,
                        finalPath,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);

            } catch (java.nio.file.AtomicMoveNotSupportedException e) {

                Files.move(
                        tempPath,
                        finalPath,
                        StandardCopyOption.REPLACE_EXISTING);
            }

        } finally {
            Files.deleteIfExists(tempPath);
        }
    }

    private static void addPdfText(
            StringBuilder content,
            int x,
            int y,
            int fontSize,
            String font,
            String text,
            String color) {

        content.append(color).append(" rg\n")
                .append("BT\n/")
                .append(font).append(" ")
                .append(fontSize).append(" Tf\n")
                .append(x).append(" ")
                .append(y).append(" Td\n")
                .append("(").append(escapePdf(text)).append(") Tj\n")
                .append("ET\n");
    }

    private static String escapePdf(String value) {

        StringBuilder result = new StringBuilder();

        for (char c : value.toCharArray()) {

            if (c == '\\' || c == '(' || c == ')') {
                result.append('\\').append(c);

            } else if (c == '\n' || c == '\r') {
                result.append(' ');

            } else if (c >= 32 && c <= 126) {
                result.append(c);

            } else {
                result.append('?');
            }
        }

        return result.toString();
    }

    private static class JobResult {

        final boolean terminal;
        final long retryAt;

        private JobResult(boolean terminal, long retryAt) {
            this.terminal = terminal;
            this.retryAt = retryAt;
        }

        static JobResult terminal() {
            return new JobResult(true, 0);
        }

        static JobResult retry(long retryAt) {
            return new JobResult(false, retryAt);
        }
    }
}
