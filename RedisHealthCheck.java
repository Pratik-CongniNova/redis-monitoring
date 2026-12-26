import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.HashMap;
import java.util.Map;

public class RedisHealthCheck {

    private static String execute(String... command) throws Exception {

        ProcessBuilder builder = new ProcessBuilder(command);
        builder.environment().put(
                "REDISCLI_AUTH",
                System.getenv("REDIS_MONITOR_PASSWORD")
        );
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

        if (process.waitFor() != 0) {
            throw new RuntimeException("Redis command failed: " + output);
        }

        return output.toString().trim();
    }

    private static Map<String, String> parse(String data) {

        Map<String, String> metrics = new HashMap<>();

        for (String line : data.split("\n")) {
            if (line.startsWith("#") || !line.contains(":")) {
                continue;
            }

            String[] parts = line.split(":", 2);
            metrics.put(parts[0], parts[1]);
        }

        return metrics;
    }

    public static void main(String[] args) {

        System.out.println("================================");
        System.out.println("       REDIS HEALTH REPORT");
        System.out.println("================================");

        try {
            String ping = execute("redis-cli", "--user",
                    "monitoruser", "PING");

            if (!ping.equals("PONG")) {
                System.out.println("Redis Status: DOWN");
                return;
            }

            Map<String, String> memory =
                    parse(execute("redis-cli", "--user",
                            "monitoruser", "INFO", "memory"));

            Map<String, String> clients =
                    parse(execute("redis-cli", "--user",
                            "monitoruser", "INFO", "clients"));

            Map<String, String> persistence =
                    parse(execute("redis-cli", "--user",
                            "monitoruser", "INFO", "persistence"));

            System.out.println("Redis Status: RUNNING");

            System.out.println("\n--- MEMORY ---");
            System.out.println("Used Memory: "
                    + memory.get("used_memory_human"));
            System.out.println("Memory Limit: "
                    + memory.get("maxmemory_human"));
            System.out.println("Policy: "
                    + memory.get("maxmemory_policy"));

            System.out.println("\n--- CLIENTS ---");
            System.out.println("Connected Clients: "
                    + clients.get("connected_clients"));
            System.out.println("Blocked Clients: "
                    + clients.get("blocked_clients"));

            System.out.println("\n--- PERSISTENCE ---");
            System.out.println("RDB Status: "
                    + persistence.get("rdb_last_bgsave_status"));
            System.out.println("AOF Enabled: "
                    + persistence.get("aof_enabled"));
            System.out.println("AOF Write Status: "
                    + persistence.get("aof_last_write_status"));

            System.out.println("\n================================");
            System.out.println("       CHECK COMPLETED");
            System.out.println("================================");

        } catch (Exception e) {
            System.err.println("Monitoring Error: " + e.getMessage());
        }
    }
}
