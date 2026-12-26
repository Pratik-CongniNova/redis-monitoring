
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class RedisBackup {

    private static final String PASSWORD_FILE =
            System.getProperty("user.home") + "/.redis-backup-password";

    private static final Path SOURCE =
            Paths.get("/var/lib/redis/dump.rdb");

    private static final Path BACKUP_DIR =
            Paths.get("/var/backups/redis");

    private static final int MAX_WAIT_SECONDS = 60;

    private static String password;

    public static void main(String[] args) throws Exception {

        try {
            password = Files.readString(
                    Paths.get(PASSWORD_FILE)).trim();

            if (password.isEmpty()) {
                throw new RuntimeException("Backup password file is empty.");
            }

            Files.createDirectories(BACKUP_DIR);

            // Trigger RDB snapshot
            ProcessBuilder builder = new ProcessBuilder(
                    "redis-cli", "--user", "backupuser", "BGSAVE"
            );

            builder.environment().put("REDISCLI_AUTH", password);

            String output = execute(builder);

            if (!output.contains("Background saving started")) {
                throw new RuntimeException(
                        "BGSAVE failed: " + output);
            }

            System.out.println("RDB snapshot started.");

            // Wait for snapshot completion
            boolean completed = false;

            for (int i = 0; i < MAX_WAIT_SECONDS; i++) {

                ProcessBuilder checkBuilder = new ProcessBuilder(
                        "redis-cli", "--user", "backupuser",
                        "INFO", "persistence"
                );

                checkBuilder.environment().put(
                        "REDISCLI_AUTH", password);

                String info = execute(checkBuilder);

                boolean running = info.contains(
                        "rdb_bgsave_in_progress:1");

                boolean successful = info.contains(
                        "rdb_last_bgsave_status:ok");

                if (!running && successful) {
                    completed = true;
                    break;
                }

                Thread.sleep(1000);
            }

            if (!completed) {
                throw new RuntimeException(
                        "RDB snapshot did not complete successfully.");
            }

            // Check source file
            if (!Files.exists(SOURCE) ||
                    Files.size(SOURCE) == 0) {
                throw new RuntimeException(
                        "RDB source file missing or empty.");
            }

            // Create timestamped backup
            String timestamp = LocalDateTime.now().format(
                    DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));

            Path destination = BACKUP_DIR.resolve(
                    "dump_" + timestamp + ".rdb");

            Files.copy(
                    SOURCE,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING
            );

            // Secure backup file
            try {
                Files.setPosixFilePermissions(
                        destination,
                        PosixFilePermissions.fromString("rw-------")
                );
            } catch (UnsupportedOperationException ignored) {
                System.err.println(
                        "Warning: POSIX permissions unavailable.");
            }

            System.out.println(
                    "Backup completed: " + destination);

            System.out.println(
                    "Backup size: " + Files.size(destination) + " bytes");

        } finally {
            password = null;
        }
    }

    private static String execute(ProcessBuilder builder)
            throws Exception {

        builder.redirectErrorStream(true);

        Process process = builder.start();

        StringBuilder output = new StringBuilder();

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream()))) {

            String line;

            while ((line = reader.readLine()) != null) {
                output.append(line).append("\n");
            }
        }

        int exitCode = process.waitFor();

        if (exitCode != 0) {
            throw new RuntimeException(
                    "Redis command failed: " + output);
        }

        return output.toString();
    }
}
