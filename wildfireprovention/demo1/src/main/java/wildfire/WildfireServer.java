package wildfire;

import ie.nci.wildfire.grpc.AlertResponse;
import ie.nci.wildfire.grpc.TelemetryRequest;
import ie.nci.wildfire.grpc.WildfireEmergencyServiceGrpc;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 服务端入口：监听端口、挂载 WildfireEmergencyService，并协调 SQLite 落库。
 */
public class WildfireServer {
    public static final int DEFAULT_PORT = 50051; // 默认 gRPC 监听端口
    private final int port;
    private final DatabaseManager dbManager;
    private Server server;

    public WildfireServer(int port, DatabaseManager dbManager) {
        this.port = port;
        this.dbManager = dbManager;
    }

    /**
     * 启动 gRPC 服务并注册 JVM 关闭钩子，确保优雅停机。
     */
    public void start() throws IOException {
        server = ServerBuilder.forPort(port)
            .addService(new WildfireServiceImpl(dbManager))
            .build()
            .start();

        System.out.println("[SERVER] WildfireEmergencyService started on port " + port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("[SERVER] Shutting down gRPC server...");
            try {
                WildfireServer.this.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }

    public void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    /**
     * 服务接口实现：处理双向流式遥测上报，计算风险分值、落库并实时回传警报。
     */
    private static class WildfireServiceImpl
            extends WildfireEmergencyServiceGrpc.WildfireEmergencyServiceImplBase {

        private final DatabaseManager db;

        private WildfireServiceImpl(DatabaseManager db) {
            this.db = db;
        }

        @Override
        public StreamObserver<TelemetryRequest> streamTelemetry(
                StreamObserver<AlertResponse> responseObserver) {

            return new StreamObserver<>() {
                @Override
                public void onNext(TelemetryRequest req) {
                    // 1. 根据温度与湿度计算 0.0~100.0 的火灾风险得分
                    double score = calculateRiskScore(req.getTemperature(), req.getHumidity());
                    // 2. 映射到 SAFE / WARNING / CRITICAL 三档等级
                    String level = classifyRiskLevel(score);
                    long now = System.currentTimeMillis();
                    String msg = String.format(
                        "Zone=%s, temp=%.1fC, humidity=%.1f%% -> %s",
                        req.getLocationId(), req.getTemperature(), req.getHumidity(), level
                    );

                    // 3. 持久化原始遥测与告警结果（若客户端未传时间戳则兜底用当前时间）
                    db.saveTelemetryAndAlert(
                        req.getLocationId(),
                        req.getTemperature(),
                        req.getHumidity(),
                        req.getTimestamp() > 0 ? req.getTimestamp() : now,
                        score,
                        level,
                        msg,
                        now
                    );

                    // 4. 实时向客户端推送告警响应
                    AlertResponse response = AlertResponse.newBuilder()
                        .setLocationId(req.getLocationId())
                        .setCurrentRiskScore(score)
                        .setRiskLevel(level)
                        .setMessage(msg)
                        .setAlertTimestamp(now)
                        .build();

                    responseObserver.onNext(response);
                }

                @Override
                public void onError(Throwable t) {
                    System.err.println("[SERVER] Stream error: " + t.getMessage());
                }

                @Override
                public void onCompleted() {
                    System.out.println("[SERVER] Telemetry stream completed. Total alerts in DB: " + db.countAlerts());
                    responseObserver.onCompleted(); // 结束服务端响应流
                }
            };
        }

        /**
         * 简化风险评分模型：温度权重 60%（15°C 起算、50°C 封顶），干燥度权重 40%。
         */
        private double calculateRiskScore(double temp, double humidity) {
            double clampedHumidity = Math.max(0.0, Math.min(100.0, humidity));
            double tempFactor = Math.max(0.0, (temp - 15.0) / 35.0) * 60.0;
            double drynessFactor = ((100.0 - clampedHumidity) / 100.0) * 40.0;
            double raw = tempFactor + drynessFactor;
            return Math.round(Math.max(0.0, Math.min(100.0, raw)) * 10.0) / 10.0;
        }

        /**
         * 风险等级阈值划分：>=75 CRITICAL，>=45 WARNING，其余 SAFE。
         */
        private String classifyRiskLevel(double score) {
            if (score >= 75.0) {
                return "CRITICAL";
            }
            if (score >= 45.0) {
                return "WARNING";
            }
            return "SAFE";
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        String dbPath = args.length > 0 ? args[0] : "data/wildfire.db"; // 支持命令行覆盖库路径
        DatabaseManager db = new DatabaseManager(dbPath);
        WildfireServer server = new WildfireServer(DEFAULT_PORT, db);
        server.start();
        server.blockUntilShutdown();
    }
}
