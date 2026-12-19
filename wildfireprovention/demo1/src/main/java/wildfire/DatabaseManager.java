package wildfire;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * SQLite 持久化管理类：负责建表、遥测与告警的事务写入，以及基础统计查询。
 */
public class DatabaseManager {
    // JDBC 连接串，指向本地 SQLite 数据库文件（如 jdbc:sqlite:data/wildfire.db）
    private final String jdbcUrl;

    public DatabaseManager(String dbFilePath) {
        Path path = Paths.get(dbFilePath);
        try {
            // 若指定了父目录（如 data/），首次启动时自动创建，避免 SQLite 报路径不存在
            if (path.getParent() != null) {
                Files.createDirectories(path.getParent());
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create DB parent directory: " + path, e);
        }
        this.jdbcUrl = "jdbc:sqlite:" + path.toString();
        initSchema(); // 启动时幂等初始化表结构
    }

    /**
     * 幂等初始化遥测日志表与火灾告警日志表。
     */
    private void initSchema() {
        String sqlTelemetry = """
            CREATE TABLE IF NOT EXISTS telemetry_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                location_id TEXT NOT NULL,
                temperature REAL NOT NULL,
                humidity REAL NOT NULL,
                timestamp INTEGER NOT NULL
            )
            """;

        String sqlAlerts = """
            CREATE TABLE IF NOT EXISTS alert_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                location_id TEXT NOT NULL,
                risk_score REAL NOT NULL,
                risk_level TEXT NOT NULL,
                message TEXT NOT NULL,
                alert_timestamp INTEGER NOT NULL
            )
            """;

        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement stmt = conn.createStatement()) {
            stmt.execute(sqlTelemetry);
            stmt.execute(sqlAlerts);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize SQLite schema", e);
        }
    }

    /**
     * 在同一事务中写入原始遥测与计算后的告警记录，保证数据一致性。
     */
    public void saveTelemetryAndAlert(
            String locationId,
            double temperature,
            double humidity,
            long timestamp,
            double riskScore,
            String riskLevel,
            String message,
            long alertTimestamp) {

        String insertTelemetry = """
            INSERT INTO telemetry_logs (location_id, temperature, humidity, timestamp)
            VALUES (?, ?, ?, ?)
            """;

        String insertAlert = """
            INSERT INTO alert_logs (location_id, risk_score, risk_level, message, alert_timestamp)
            VALUES (?, ?, ?, ?, ?)
            """;

        try (Connection conn = DriverManager.getConnection(jdbcUrl)) {
            conn.setAutoCommit(false); // 关闭自动提交，启用手动事务
            try (PreparedStatement psT = conn.prepareStatement(insertTelemetry);
                 PreparedStatement psA = conn.prepareStatement(insertAlert)) {

                // 写入遥测数据
                psT.setString(1, locationId);
                psT.setDouble(2, temperature);
                psT.setDouble(3, humidity);
                psT.setLong(4, timestamp);
                psT.executeUpdate();

                // 写入告警评估结果
                psA.setString(1, locationId);
                psA.setDouble(2, riskScore);
                psA.setString(3, riskLevel);
                psA.setString(4, message);
                psA.setLong(5, alertTimestamp);
                psA.executeUpdate();

                conn.commit(); // 两张表均成功后提交
            } catch (SQLException e) {
                conn.rollback(); // 任一写入失败则回滚
                throw e;
            }
        } catch (SQLException e) {
            // MVP 阶段记录错误日志但不中断流式通道，避免单条脏数据拖垮整个连接
            System.err.println("[DB ERROR] " + e.getMessage());
        }
    }

    /**
     * 返回当前告警表总记录数，用于联调验收与流结束汇总。
     */
    public int countAlerts() {
        String sql = "SELECT COUNT(*) FROM alert_logs";
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : 0;
        } catch (SQLException e) {
            return -1;
        }
        
    }

    public record AlertRecord(
            int id,
            String locationId,
            double riskScore,
            String riskLevel,
            String message,
            long alertTimestamp) {}

            
    /**
     * 查询最近 N 条告警记录，供 Swing 历史面板展示。
     */
    public java.util.List<AlertRecord> recentAlerts(int limit) {
        String sql = """
            SELECT id, location_id, risk_score, risk_level, message, alert_timestamp
            FROM alert_logs
            ORDER BY id DESC
            LIMIT ?
            """;
        java.util.List<AlertRecord> list = new java.util.ArrayList<>();
        try (Connection conn = DriverManager.getConnection(jdbcUrl);
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setInt(1, Math.max(1, limit));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    list.add(new AlertRecord(
                        rs.getInt("id"),
                        rs.getString("location_id"),
                        rs.getDouble("risk_score"),
                        rs.getString("risk_level"),
                        rs.getString("message"),
                        rs.getLong("alert_timestamp")
                    ));
                }
            }
        } catch (SQLException e) {
            System.err.println("[DB QUERY ERROR] " + e.getMessage());
        }
        return list;
    }
}