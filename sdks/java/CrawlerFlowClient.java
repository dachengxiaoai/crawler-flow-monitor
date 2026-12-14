import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

/**
 * Zero-dependency Java (JDK 11+) SDK for Crawler Flow Monitor.
 * Fail-open design: async HTTP with 1.5s timeout so business jobs never block.
 *
 * Usage:
 *   try (CrawlerFlowClient.MonitorTask task = new CrawlerFlowClient.Builder("java-order-sync", "order_sync_job")
 *           .category("etl_sync")
 *           .sourceNode("mysql.prod.orders")
 *           .modelName("SpringBatch-JDBC")
 *           .datasetName("dw.dwd_orders")
 *           .totalExpected(5000)
 *           .description("每小时增量同步订单主表并写入数仓 dw.dwd_orders")
 *           .build()) {
 *       task.register();
 *       task.tick(100, 99, 1, "order_id=100", "BATCH_UPSERT", "Synced 99/100");
 *       task.complete("completed", "All batches finished");
 *   }
 */
public final class CrawlerFlowClient {

    private static final String DEFAULT_URL = resolveDefaultUrl();
    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(1500))
        .build();

    private CrawlerFlowClient() {}

    private static String resolveDefaultUrl() {
        String env = System.getenv("MONITOR_SERVER_URL");
        String url = (env != null && !env.isBlank()) ? env : "http://127.0.0.1:8765";
        return url.replaceAll("/+$", "");
    }

    /** Send any single-call upsert JSON payload directly to /api/v1/tasks/report. */
    public static void reportRaw(String baseUrl, String jsonPayload) {
        postAsync(baseUrl, "/api/v1/tasks/report", jsonPayload);
    }

    private static void postAsync(String baseUrl, String path, String jsonBody) {
        try {
            String target = (baseUrl != null && !baseUrl.isBlank())
                ? baseUrl.replaceAll("/+$", "")
                : DEFAULT_URL;
            HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(target + path))
                .timeout(Duration.ofMillis(1500))
                .header("Content-Type", "application/json; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8))
                .build();
            HTTP_CLIENT.sendAsync(req, HttpResponse.BodyHandlers.discarding());
        } catch (Exception ignored) {
            // Fail-open: monitor outage must never crash business services
        }
    }

    private static String esc(String value) {
        if (value == null) return "";
        StringBuilder sb = new StringBuilder(value.length() + 16);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    public static final class Builder {
        private final String taskId;
        private final String name;
        private String category = "etl_sync";
        private String sourceNode = "java.source";
        private String workerNode;
        private String modelName = "JVM-Service";
        private String modelProvider = "java-" + Runtime.version().feature();
        private String targetNode;
        private String datasetName;
        private long totalExpected = 0;
        private String description = "";
        private String cmdline = "";
        private String cwd = System.getProperty("user.dir", "");
        private String restartCmd = "";
        private String monitorUrl = DEFAULT_URL;

        public Builder(String taskId, String name) {
            this.taskId = Objects.requireNonNull(taskId, "taskId is required");
            this.name = Objects.requireNonNull(name, "name is required");
        }

        public Builder category(String category) { this.category = category; return this; }
        public Builder sourceNode(String sourceNode) { this.sourceNode = sourceNode; return this; }
        public Builder workerNode(String workerNode) { this.workerNode = workerNode; return this; }
        public Builder modelName(String modelName) { this.modelName = modelName; return this; }
        public Builder modelProvider(String modelProvider) { this.modelProvider = modelProvider; return this; }
        public Builder targetNode(String targetNode) { this.targetNode = targetNode; return this; }
        public Builder datasetName(String datasetName) { this.datasetName = datasetName; return this; }
        public Builder totalExpected(long totalExpected) { this.totalExpected = Math.max(0, totalExpected); return this; }
        public Builder description(String description) { this.description = description; return this; }
        public Builder cmdline(String cmdline) { this.cmdline = cmdline; return this; }
        public Builder cwd(String cwd) { this.cwd = cwd; return this; }
        public Builder restartCmd(String restartCmd) { this.restartCmd = restartCmd; return this; }
        public Builder monitorUrl(String monitorUrl) { this.monitorUrl = monitorUrl; return this; }

        public MonitorTask build() {
            return new MonitorTask(this);
        }
    }

    public static final class MonitorTask implements AutoCloseable {
        private final String baseUrl;
        private final String taskId;
        private final String name;
        private final String category;
        private final String sourceNode;
        private final String workerNode;
        private final String modelName;
        private final String modelProvider;
        private final String targetNode;
        private final String datasetName;
        private final long totalExpected;
        private final String description;
        private final String cmdline;
        private final String cwd;
        private final String restartCmd;
        private final long pid;

        private long processed = 0;
        private long success = 0;
        private long failed = 0;
        private String cursor = "init";
        private String stage = "INIT";
        private long lastTickNanos = System.nanoTime();
        private long lastTickProcessed = 0;
        private boolean closed = false;

        private MonitorTask(Builder b) {
            this.baseUrl = b.monitorUrl;
            this.taskId = b.taskId;
            this.name = b.name;
            this.category = b.category;
            this.sourceNode = b.sourceNode;
            this.workerNode = b.workerNode != null ? b.workerNode : "worker." + b.name;
            this.modelName = b.modelName;
            this.modelProvider = b.modelProvider;
            this.datasetName = b.datasetName != null ? b.datasetName : b.name;
            this.targetNode = b.targetNode != null ? b.targetNode : "dataset." + this.datasetName;
            this.totalExpected = b.totalExpected;
            this.description = b.description != null ? b.description : "";
            this.cwd = b.cwd != null ? b.cwd : "";
            this.cmdline = b.cmdline != null ? b.cmdline : "";
            this.restartCmd = (b.restartCmd != null && !b.restartCmd.isBlank()) ? b.restartCmd : this.cmdline;
            this.pid = ProcessHandle.current().pid();
        }

        public void register() {
            String json = String.format(
                "{\"task_id\":\"%s\",\"name\":\"%s\",\"category\":\"%s\",\"pid\":%d,"
                + "\"cmdline\":\"%s\",\"cwd\":\"%s\",\"restart_cmd\":\"%s\","
                + "\"source_node\":\"%s\",\"worker_node\":\"%s\",\"model_name\":\"%s\","
                + "\"model_provider\":\"%s\",\"target_node\":\"%s\",\"dataset_name\":\"%s\","
                + "\"total_expected\":%d,\"description\":\"%s\"}",
                esc(taskId), esc(name), esc(category), pid,
                esc(cmdline), esc(cwd), esc(restartCmd),
                esc(sourceNode), esc(workerNode), esc(modelName),
                esc(modelProvider), esc(targetNode), esc(datasetName),
                totalExpected, esc(description)
            );
            postAsync(baseUrl, "/api/v1/tasks/register", json);
        }

        public synchronized void tick(long processedDelta, long successDelta, long failedDelta,
                                      String currentCursor, String stageName, String recentLog) {
            this.processed += Math.max(0, processedDelta);
            this.success += Math.max(0, successDelta);
            this.failed += Math.max(0, failedDelta);
            if (currentCursor != null) this.cursor = currentCursor;
            if (stageName != null) this.stage = stageName;

            long now = System.nanoTime();
            double dt = Math.max(0.05, (now - lastTickNanos) / 1_000_000_000.0);
            double rps = (this.processed - lastTickProcessed) / dt;
            lastTickNanos = now;
            lastTickProcessed = this.processed;

            String json = String.format(
                java.util.Locale.US,
                "{\"status\":\"running\",\"processed_records\":%d,\"success_records\":%d,"
                + "\"failed_records\":%d,\"current_cursor\":\"%s\",\"rps\":%.2f,"
                + "\"stage\":\"%s\",\"recent_log\":\"%s\"}",
                processed, success, failed, esc(cursor), rps,
                esc(stage), esc(recentLog != null ? recentLog : "")
            );
            postAsync(baseUrl, "/api/v1/tasks/" + taskId + "/heartbeat", json);
        }

        public void reportError(String errorType, String message, Throwable throwable) {
            String stack = "";
            if (throwable != null) {
                StringWriter sw = new StringWriter();
                throwable.printStackTrace(new PrintWriter(sw));
                stack = sw.toString();
                if (stack.length() > 1500) stack = stack.substring(0, 1500);
            }
            String json = String.format(
                "{\"severity\":\"error\",\"error_type\":\"%s\",\"stage\":\"%s\","
                + "\"cursor_at_error\":\"%s\",\"message\":\"%s\",\"stack_excerpt\":\"%s\"}",
                esc(errorType), esc(stage), esc(cursor), esc(message), esc(stack)
            );
            postAsync(baseUrl, "/api/v1/tasks/" + taskId + "/event", json);
        }

        public synchronized void complete(String status, String summary) {
            this.closed = true;
            String finalStatus = "failed".equals(status) ? "failed" : "completed";
            String json = String.format(
                "{\"status\":\"%s\",\"processed_records\":%d,\"success_records\":%d,"
                + "\"failed_records\":%d,\"current_cursor\":\"%s\",\"summary\":\"%s\"}",
                finalStatus, processed, success, failed, esc(cursor), esc(summary)
            );
            postAsync(baseUrl, "/api/v1/tasks/" + taskId + "/complete", json);
        }

        @Override
        public void close() {
            if (!closed) {
                complete("completed", "Task closed cleanly");
            }
        }
    }
}
