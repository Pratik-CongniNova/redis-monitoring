package com.pdf.producer;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

import java.io.FileInputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

public class PdfJobProducer {

    private static final String CONFIG_FILE =
            "config/producer.properties";

    public static void main(String[] args) {

        Properties config = new Properties();

        boolean once = args.length > 0
                && "--once".equals(args[0]);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Producer shutdown requested.");
        }));

        try (FileInputStream input =
                     new FileInputStream(CONFIG_FILE)) {

            config.load(input);

            int batchSize = Integer.parseInt(
                    config.getProperty(
                            "producer.batch.size", "10"));

            long pollInterval = Long.parseLong(
                    config.getProperty(
                            "producer.poll.interval.ms", "5000"));

            if (batchSize <= 0 || pollInterval <= 0) {
                throw new IllegalArgumentException(
                        "Batch size and polling interval must be positive.");
            }

            System.out.println("PDF Job Producer starting...");
            System.out.println("Batch size: " + batchSize);
            System.out.println("Polling interval: "
                    + pollInterval + " ms");

            do {

                int published;

                try {
                    published = processBatch(
                            config, batchSize);

                } catch (Exception e) {

                    System.err.println(
                            "Producer cycle failed: "
                                    + e.getMessage());

                    published = -1;
                }

                if (once) {
                    break;
                }

                Thread.sleep(pollInterval);

            } while (!Thread.currentThread().isInterrupted());

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            System.out.println(
                    "Producer shutdown requested.");

        } catch (Exception e) {

            System.err.println(
                    "Producer startup failed:");

            e.printStackTrace();

            System.exit(1);
        }

        System.out.println("PDF Job Producer stopped.");
    }

    private static int processBatch(
            Properties config,
            int batchSize) throws Exception {

        String jdbcUrl = config.getProperty("postgres.url")
                + "?sslmode="
                + config.getProperty("postgres.sslmode")
                + "&sslrootcert="
                + config.getProperty("postgres.sslrootcert")
                + "&sslcert="
                + config.getProperty("postgres.sslcert")
                + "&sslkey="
                + config.getProperty("postgres.sslkey");

        String dbUser =
                config.getProperty("postgres.username");

        String dbPassword =
                config.getProperty("postgres.password");

        String redisHost =
                config.getProperty("redis.host");

        int redisPort = Integer.parseInt(
                config.getProperty("redis.port"));

        String redisUser =
                config.getProperty("redis.username");

        String redisPassword =
                config.getProperty("redis.password");

        String stream =
                config.getProperty("redis.stream");

        try (Jedis jedis = new Jedis(redisHost, redisPort);
             Connection connection =
                     DriverManager.getConnection(
                             jdbcUrl, dbUser, dbPassword)) {

            jedis.auth(redisUser, redisPassword);
            jedis.ping();

            System.out.println(
                    "Redis connection successful.");

            System.out.println(
                    "PostgreSQL connection successful.");

            int published = 0;

            for (int i = 0; i < batchSize; i++) {

                int result = processOneJob(
                        connection, jedis, stream);

                if (result == 0) {
                    break;
                }

                if (result < 0) {
                    return -1;
                }

                published++;
            }

            System.out.println(
                    "Jobs published in this batch: "
                            + published);

            return published;
        }
    }

    private static int processOneJob(
            Connection connection,
            Jedis jedis,
            String stream) throws SQLException {

        Long jobId = null;

        connection.setAutoCommit(false);

        try {

            String selectSql = """
                    SELECT o.job_id, j.report_id
                    FROM pdf_job_outbox o
                    JOIN pdf_jobs j
                      ON j.job_id = o.job_id
                    WHERE o.status = 'pending'
                      AND j.status = 'pending'
                      AND o.attempts < j.max_attempts
                    ORDER BY o.created_at, o.job_id
                    LIMIT 1
                    FOR UPDATE OF o, j SKIP LOCKED
                    """;

            long reportId;

            try (PreparedStatement statement =
                         connection.prepareStatement(selectSql);
                 ResultSet resultSet =
                         statement.executeQuery()) {

                if (!resultSet.next()) {

                    connection.commit();

                    return 0;
                }

                jobId = resultSet.getLong("job_id");

                reportId =
                        resultSet.getLong("report_id");
            }

            Map<String, String> message =
                    new LinkedHashMap<>();

            message.put(
                    "job_id",
                    jobId.toString());

            message.put(
                    "report_id",
                    Long.toString(reportId));

            message.put(
                    "event_type",
                    "pdf.generate");

            // Check whether this database job was already enqueued.

            StreamEntryID streamId =
                    findExistingStreamId(jedis, stream, jobId);

            if (streamId != null) {

                System.out.println(
                        "Recovered existing Redis message for job "
                                + jobId + " | Redis ID " + streamId);

            } else {

                // Publish only when no matching job exists.

                streamId = jedis.xadd(
                        stream,
                        StreamEntryID.NEW_ENTRY,
                        message
                );

                System.out.println(
                        "Enqueued new Redis message for job "
                                + jobId + " | Redis ID " + streamId);
            }

            // Update PostgreSQL PDF job status.

            String updateJobSql = """
                    UPDATE pdf_jobs
                    SET status = 'queued'
                    WHERE job_id = ?
                      AND status = 'pending'
                    """;

            try (PreparedStatement statement =
                         connection.prepareStatement(
                                 updateJobSql)) {

                statement.setLong(1, jobId);

                if (statement.executeUpdate() != 1) {

                    throw new SQLException(
                            "Could not update PDF job "
                                    + jobId);
                }
            }

            // Update PostgreSQL outbox.

            String updateOutboxSql = """
                    UPDATE pdf_job_outbox
                    SET status = 'published',
                        redis_stream_id = ?,
                        attempts = attempts + 1,
                        published_at = CURRENT_TIMESTAMP,
                        last_error = NULL
                    WHERE job_id = ?
                      AND status = 'pending'
                    """;

            try (PreparedStatement statement =
                         connection.prepareStatement(
                                 updateOutboxSql)) {

                statement.setString(
                        1, streamId.toString());

                statement.setLong(2, jobId);

                if (statement.executeUpdate() != 1) {

                    throw new SQLException(
                            "Could not update outbox for job "
                                    + jobId);
                }
            }

            // Commit PostgreSQL transaction.

            connection.commit();

            System.out.println(
                    "Published job " + jobId
                            + " | Report " + reportId
                            + " | Redis ID " + streamId);

            return 1;

        } catch (Exception e) {

            try {
                connection.rollback();

            } catch (SQLException rollbackError) {

                System.err.println(
                        "Transaction rollback failed: "
                                + rollbackError.getMessage());
            }

            if (jobId != null) {
                recordFailure(
                        connection, jobId, e);
            }

            System.err.println(
                    "Failed to publish job "
                            + jobId + ": "
                            + e.getMessage());

            return -1;

        } finally {

            connection.setAutoCommit(true);
        }
    }

    private static StreamEntryID findExistingStreamId(
            Jedis jedis,
            String stream,
            long jobId) {

        java.util.List<redis.clients.jedis.resps.StreamEntry> entries =
                jedis.xrange(stream, "-", "+");

        String expectedJobId = Long.toString(jobId);

        for (redis.clients.jedis.resps.StreamEntry entry : entries) {

            String existingJobId = entry.getFields().get("job_id");

            if (expectedJobId.equals(existingJobId)) {
                return entry.getID();
            }
        }

        return null;
    }

    private static void recordFailure(
            Connection connection,
            long jobId,
            Exception error) {

        try {

            String message = error.getMessage();

            if (message == null) {
                message =
                        error.getClass().getSimpleName();
            }

            if (message.length() > 2000) {
                message = message.substring(0, 2000);
            }

            String sql = """
                    UPDATE pdf_job_outbox o
                    SET attempts = o.attempts + 1,
                        last_error = ?
                    WHERE o.job_id = ?
                      AND o.status = 'pending'
                      AND o.attempts < (
                          SELECT j.max_attempts
                          FROM pdf_jobs j
                          WHERE j.job_id = o.job_id
                      )
                    """;

            connection.setAutoCommit(false);

            try (PreparedStatement statement =
                         connection.prepareStatement(sql)) {

                statement.setString(1, message);
                statement.setLong(2, jobId);

                int updated =
                        statement.executeUpdate();

                if (updated == 1) {

                    System.err.println(
                            "Recorded failure for job "
                                    + jobId);

                } else {

                    System.err.println(
                            "Retry limit reached or job "
                                    + "no longer pending: "
                                    + jobId);
                }
            }

            connection.commit();

        } catch (SQLException e) {

            try {
                connection.rollback();

            } catch (SQLException rollbackError) {

                System.err.println(
                        "Failure-record rollback failed.");
            }

            System.err.println(
                    "Could not record publishing failure: "
                            + e.getMessage());
        }
    }
}
