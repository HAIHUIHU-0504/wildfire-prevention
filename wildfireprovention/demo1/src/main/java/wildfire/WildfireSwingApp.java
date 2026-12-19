package wildfire;

import ie.nci.wildfire.grpc.AlertResponse;
import ie.nci.wildfire.grpc.TelemetryRequest;
import ie.nci.wildfire.grpc.WildfireEmergencyServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTabbedPane;
import javax.swing.JTable;
import javax.swing.JTextField;
import javax.swing.SwingConstants;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;

/**
 * Wildfire Monitoring System Swing 客户端：
 * 提供双向流连接管理、实时遥测模拟上报、高对比风险分级表格以及 SQLite 历史回查。
 */
public class WildfireSwingApp {
    private static final DateTimeFormatter TIME_FMT =
        DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    private final JFrame frame = new JFrame("Wildfire Monitoring Console (gRPC + SQLite)");
    private final JTextField hostField = new JTextField("localhost", 10);
    private final JTextField portField = new JTextField(String.valueOf(WildfireServer.DEFAULT_PORT), 5);
    private final JButton connectBtn = new JButton("Connect Stream");
    private final JButton disconnectBtn = new JButton("Disconnect");
    private final JLabel statusLabel = new JLabel("Disconnected");

    private final JLabel totalCountLabel = new JLabel("0", SwingConstants.CENTER);
    private final JLabel criticalCountLabel = new JLabel("0", SwingConstants.CENTER);
    private final JLabel latestRiskLabel = new JLabel("N/A", SwingConstants.CENTER);

    private final JComboBox<String> zoneCombo = new JComboBox<>(new String[]{"Zone-A", "Zone-B", "Zone-C"});
    private final JTextField tempField = new JTextField("36.5", 6);
    private final JTextField humidityField = new JTextField("28.0", 6);

    private final DefaultTableModel liveModel = new DefaultTableModel(
        new Object[]{"Time", "Zone", "Risk Score", "Level", "Message"}, 0
    ) {
        @Override
        public boolean isCellEditable(int row, int column) {
            return false;
        }
    };

    private final DefaultTableModel historyModel = new DefaultTableModel(
        new Object[]{"ID", "Zone", "Risk Score", "Level", "Message", "Timestamp"}, 0
    ) {
        @Override
        public boolean isCellEditable(int row, int column) {
            return false;
        }
    };

    private ManagedChannel channel;
    private StreamObserver<TelemetryRequest> requestObserver;
    private DatabaseManager dbManager;

    private int totalCount = 0;
    private int criticalCount = 0;

    public WildfireSwingApp() {
        initDbSafe();
        buildUi();
        refreshHistoryTable();
    }

    private void initDbSafe() {
        try {
            dbManager = new DatabaseManager("data/wildfire.db");
        } catch (Exception e) {
            dbManager = null;
        }
    }

    private void buildUi() {
        frame.setDefaultCloseOperation(JFrame.DISPOSE_ON_CLOSE);
        frame.setSize(920, 600);
        frame.setLocationRelativeTo(null);
        frame.setLayout(new BorderLayout(10, 10));

        // 顶部：连接控制栏（对齐与留白遵循清晰操作层级）
        JPanel topBar = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 8));
        topBar.setBorder(BorderFactory.createEmptyBorder(6, 10, 0, 10));
        topBar.add(new JLabel("Host:"));
        topBar.add(hostField);
        topBar.add(new JLabel("Port:"));
        topBar.add(portField);
        topBar.add(connectBtn);
        topBar.add(disconnectBtn);
        statusLabel.setForeground(new Color(120, 120, 120));
        topBar.add(statusLabel);
        disconnectBtn.setEnabled(false);
        frame.add(topBar, BorderLayout.NORTH);

        // 中部：Tab 页（Live Monitor + DB History）
        JTabbedPane tabs = new JTabbedPane();
        tabs.addTab("Live Monitor", buildLiveTab());
        tabs.addTab("History (SQLite)", buildHistoryTab());
        frame.add(tabs, BorderLayout.CENTER);

        // 绑定交互事件
        connectBtn.addActionListener(e -> connectStream());
        disconnectBtn.addActionListener(e -> disconnectStream());
        frame.addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosed(java.awt.event.WindowEvent e) {
                disconnectStream();
            }
        });
    }

    private JPanel buildLiveTab() {
        JPanel panel = new JPanel(new BorderLayout(10, 10));
        panel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));

        // 摘要卡片区
        JPanel cards = new JPanel(new GridLayout(1, 3, 10, 0));
        cards.add(wrapCard("Alerts Received", totalCountLabel, new Color(33, 37, 41)));
        cards.add(wrapCard("Critical Zones", criticalCountLabel, new Color(185, 28, 28)));
        cards.add(wrapCard("Latest Risk", latestRiskLabel, new Color(180, 83, 9)));
        panel.add(cards, BorderLayout.NORTH);

        // 实时告警表格 + 高对比分级着色
        JTable table = new JTable(liveModel);
        table.setRowHeight(24);
        table.getColumnModel().getColumn(3).setCellRenderer(new RiskLevelRenderer());
        panel.add(new JScrollPane(table), BorderLayout.CENTER);

        // 底部：手动模拟上报 + 3 档预设一键发流
        JPanel controlBox = new JPanel(new GridLayout(2, 1, 6, 6));
        JPanel sendRow = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 4));
        JButton sendBtn = new JButton("Send Telemetry");
        sendBtn.addActionListener(e -> sendSingleTelemetry());
        sendRow.add(new JLabel("Zone:"));
        sendRow.add(zoneCombo);
        sendRow.add(new JLabel("Temp (°C):"));
        sendRow.add(tempField);
        sendRow.add(new JLabel("Humidity (%):"));
        sendRow.add(humidityField);
        sendRow.add(sendBtn);

        JPanel presetRow = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 4));
        JButton safeBtn = new JButton("Preset: SAFE");
        JButton warnBtn = new JButton("Preset: WARNING");
        JButton critBtn = new JButton("Preset: CRITICAL");
        safeBtn.addActionListener(e -> sendBatch(List.of(
            buildRequest("Zone-A", 22.0, 68.0)
        )));
        warnBtn.addActionListener(e -> sendBatch(List.of(
            buildRequest("Zone-A", 36.5, 28.0)
        )));
        critBtn.addActionListener(e -> sendBatch(List.of(
            buildRequest("Zone-B", 46.0, 12.0)
        )));
        presetRow.add(safeBtn);
        presetRow.add(warnBtn);
        presetRow.add(critBtn);

        controlBox.add(sendRow);
        controlBox.add(presetRow);
        panel.add(controlBox, BorderLayout.SOUTH);

        return panel;
    }

    private JPanel buildHistoryTab() {
        JPanel panel = new JPanel(new BorderLayout(8, 8));
        panel.setBorder(BorderFactory.createEmptyBorder(10, 10, 10, 10));

        JTable table = new JTable(historyModel);
        table.setRowHeight(24);
        table.getColumnModel().getColumn(3).setCellRenderer(new RiskLevelRenderer());
        panel.add(new JScrollPane(table), BorderLayout.CENTER);

        JPanel bottom = new JPanel(new FlowLayout(FlowLayout.RIGHT));
        JButton refreshBtn = new JButton("Refresh from SQLite");
        refreshBtn.addActionListener(e -> refreshHistoryTable());
        bottom.add(refreshBtn);
        panel.add(bottom, BorderLayout.SOUTH);
        return panel;
    }

    private JPanel wrapCard(String title, JLabel valueLabel, Color accent) {
        JPanel card = new JPanel(new BorderLayout(4, 4));
        card.setBorder(BorderFactory.createCompoundBorder(
            BorderFactory.createLineBorder(new Color(210, 214, 220)),
            BorderFactory.createEmptyBorder(8, 12, 8, 12)
        ));
        JLabel titleLbl = new JLabel(title, SwingConstants.CENTER);
        titleLbl.setFont(titleLbl.getFont().deriveFont(Font.PLAIN, 12f));
        valueLabel.setFont(valueLabel.getFont().deriveFont(Font.BOLD, 20f));
        valueLabel.setForeground(accent);
        card.add(titleLbl, BorderLayout.NORTH);
        card.add(valueLabel, BorderLayout.CENTER);
        card.setPreferredSize(new Dimension(0, 72));
        return card;
    }

    private void connectStream() {
        String host = hostField.getText().trim();
        int port;
        try {
            port = Integer.parseInt(portField.getText().trim());
        } catch (NumberFormatException ex) {
            showError("Invalid port number.");
            return;
        }

        disconnectStream();
        channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        WildfireEmergencyServiceGrpc.WildfireEmergencyServiceStub stub =
            WildfireEmergencyServiceGrpc.newStub(channel);

        requestObserver = stub.streamTelemetry(new StreamObserver<>() {
            @Override
            public void onNext(AlertResponse alert) {
                SwingUtilities.invokeLater(() -> appendAlert(alert));
            }

            @Override
            public void onError(Throwable t) {
                SwingUtilities.invokeLater(() -> {
                    statusLabel.setText("Error: " + t.getMessage());
                    statusLabel.setForeground(new Color(185, 28, 28));
                    setConnectedState(false);
                });
            }

            @Override
            public void onCompleted() {
                SwingUtilities.invokeLater(() -> {
                    statusLabel.setText("Stream completed");
                    statusLabel.setForeground(new Color(21, 128, 61));
                    setConnectedState(false);
                    refreshHistoryTable();
                });
            }
        });

        statusLabel.setText("Connected (" + host + ":" + port + ")");
        statusLabel.setForeground(new Color(21, 128, 61));
        setConnectedState(true);
    }

    private void disconnectStream() {
        if (requestObserver != null) {
            try {
                requestObserver.onCompleted();
            } catch (Exception ignored) {
            }
            requestObserver = null;
        }
        if (channel != null) {
            try {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            channel = null;
        }
        SwingUtilities.invokeLater(() -> {
            statusLabel.setText("Disconnected");
            statusLabel.setForeground(new Color(120, 120, 120));
            setConnectedState(false);
        });
    }

    private void setConnectedState(boolean connected) {
        connectBtn.setEnabled(!connected);
        disconnectBtn.setEnabled(connected);
    }

    private void sendSingleTelemetry() {
        if (requestObserver == null) {
            showError("Please connect the gRPC stream first.");
            return;
        }
        double temp;
        double humidity;
        try {
            temp = Double.parseDouble(tempField.getText().trim());
            humidity = Double.parseDouble(humidityField.getText().trim());
        } catch (NumberFormatException ex) {
            showError("Temperature and humidity must be valid numbers.");
            return;
        }
        if (Double.isNaN(temp) || Double.isNaN(humidity) || humidity < 0 || humidity > 100) {
            showError("Humidity must be between 0 and 100.");
            return;
        }
        String zone = (String) zoneCombo.getSelectedItem();
        requestObserver.onNext(buildRequest(zone, temp, humidity));
    }

    private void sendBatch(List<TelemetryRequest> batch) {
        if (requestObserver == null) {
            showError("Please connect the gRPC stream first.");
            return;
        }
        for (TelemetryRequest req : batch) {
            requestObserver.onNext(req);
        }
    }

    private void appendAlert(AlertResponse alert) {
        totalCount++;
        if ("CRITICAL".equalsIgnoreCase(alert.getRiskLevel())) {
            criticalCount++;
        }
        totalCountLabel.setText(String.valueOf(totalCount));
        criticalCountLabel.setText(String.valueOf(criticalCount));
        latestRiskLabel.setText(String.format("%.1f (%s)", alert.getCurrentRiskScore(), alert.getRiskLevel()));

        String timeStr = TIME_FMT.format(Instant.ofEpochMilli(alert.getAlertTimestamp()));
        liveModel.insertRow(0, new Object[]{
            timeStr,
            alert.getLocationId(),
            String.format("%.1f", alert.getCurrentRiskScore()),
            alert.getRiskLevel(),
            alert.getMessage()
        });
    }

    private void refreshHistoryTable() {
        if (dbManager == null) {
            return;
        }
        List<DatabaseManager.AlertRecord> rows = dbManager.recentAlerts(50);
        historyModel.setRowCount(0);
        for (DatabaseManager.AlertRecord r : rows) {
            historyModel.addRow(new Object[]{
                r.id(),
                r.locationId(),
                String.format("%.1f", r.riskScore()),
                r.riskLevel(),
                r.message(),
                TIME_FMT.format(Instant.ofEpochMilli(r.alertTimestamp()))
            });
        }
    }

    private TelemetryRequest buildRequest(String zone, double temp, double humidity) {
        return TelemetryRequest.newBuilder()
            .setLocationId(zone)
            .setTemperature(temp)
            .setHumidity(humidity)
            .setTimestamp(System.currentTimeMillis())
            .build();
    }

    private void showError(String msg) {
        JOptionPane.showMessageDialog(frame, msg, "Input / Connection Notice", JOptionPane.WARNING_MESSAGE);
    }

    private static class RiskLevelRenderer extends DefaultTableCellRenderer {
        @Override
        public java.awt.Component getTableCellRendererComponent(
                JTable table, Object value, boolean isSelected, boolean hasFocus, int row, int column) {
            super.getTableCellRendererComponent(table, value, isSelected, hasFocus, row, column);
            setHorizontalAlignment(SwingConstants.CENTER);
            String level = value == null ? "" : value.toString();
            setFont(getFont().deriveFont(Font.BOLD));
            if ("CRITICAL".equalsIgnoreCase(level)) {
                setBackground(new Color(254, 226, 226));
                setForeground(new Color(153, 27, 27));
            } else if ("WARNING".equalsIgnoreCase(level)) {
                setBackground(new Color(254, 243, 199));
                setForeground(new Color(146, 64, 14));
            } else {
                setBackground(new Color(220, 252, 231));
                setForeground(new Color(22, 101, 52));
            }
            return this;
        }
    }

    public void show() {
        frame.setVisible(true);
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> {
            try {
                UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName());
            } catch (Exception ignored) {
            }
            new WildfireSwingApp().show();
        });
    }
}