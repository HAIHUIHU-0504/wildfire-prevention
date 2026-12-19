package wildfire;

import ie.nci.wildfire.grpc.AlertResponse;
import ie.nci.wildfire.grpc.TelemetryRequest;
import ie.nci.wildfire.grpc.WildfireEmergencyServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * gRPC 客户端/冒烟测试入口：模拟传感器连续上报温湿度，并接收服务端实时警报。
 */
public class WildfireClient {
    public static void main(String[] args) throws InterruptedException {
        String host = args.length > 0 ? args[0] : "localhost";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : WildfireServer.DEFAULT_PORT;

        // MVP 本地联调使用明文通道（usePlaintext）；生产/答辩若要求 TLS 再替换凭据
        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
            .usePlaintext()
            .build();

        CountDownLatch latch = new CountDownLatch(1); // 等待服务端流结束信号
        WildfireEmergencyServiceGrpc.WildfireEmergencyServiceStub asyncStub =
            WildfireEmergencyServiceGrpc.newStub(channel);

        // 建立双向流并注册服务端响应回调
        StreamObserver<TelemetryRequest> requestObserver = asyncStub.streamTelemetry(
            new StreamObserver<>() {
                @Override
                public void onNext(AlertResponse alert) {
                    System.out.printf(
                        "[ALERT] zone=%s score=%.1f level=%s msg=\"%s\"%n",
                        alert.getLocationId(),
                        alert.getCurrentRiskScore(),
                        alert.getRiskLevel(),
                        alert.getMessage()
                    );
                }

                @Override
                public void onError(Throwable t) {
                    System.err.println("[CLIENT] Stream failed: " + t.getMessage());
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    System.out.println("[CLIENT] Server finished stream.");
                    latch.countDown();
                }
            }
        );

        // 构造覆盖 SAFE / WARNING / CRITICAL 三种场景的测试样本
        List<TelemetryRequest> samples = List.of(
            buildSample("Zone-A", 22.0, 68.0),
            buildSample("Zone-A", 36.5, 28.0),
            buildSample("Zone-B", 46.0, 12.0)
        );

        try {
            for (TelemetryRequest req : samples) {
                System.out.println("[CLIENT] Sending " + req.getLocationId() + " temp=" + req.getTemperature());
                requestObserver.onNext(req);
                Thread.sleep(400); // 模拟传感器采样间隔
            }
            requestObserver.onCompleted(); // 告知服务端请求流发送完毕
            if (!latch.await(10, TimeUnit.SECONDS)) {
                System.err.println("[CLIENT] Timed out waiting for server completion.");
            }
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); // 清理连接资源
        }
    }

    private static TelemetryRequest buildSample(String zone, double temp, double humidity) {
        return TelemetryRequest.newBuilder()
            .setLocationId(zone)
            .setTemperature(temp)
            .setHumidity(humidity)
            .setTimestamp(System.currentTimeMillis())
            .build();
    }
}